import os
import json
import time
import uuid
import signal
from datetime import datetime, timezone
import requests

# ---- Config -------------------------------------------------

REVENIUM_API_URL = os.getenv("REVENIUM_API_URL", "https://api.dev.hcapp.io/meter/v2/ai/completions")
REVENIUM_API_KEY = os.getenv("REVENIUM_METERING_API_KEY")
ORG_ID = os.getenv("REVENIUM_ORG_ID", "ark_poc")
PRODUCT_ID = os.getenv("REVENIUM_PRODUCT_ID")  # optional

TRACE_FILE = os.getenv("OTEL_TRACE_FILE", "/var/log/otel/ark-traces.jsonl")
CHECKPOINT_FILE = os.getenv("CHECKPOINT_FILE", "/var/lib/bridge/checkpoint.json")

POLL_INTERVAL_SECONDS = float(os.getenv("POLL_INTERVAL_SECONDS", "0.5"))
MAX_DEDUPE_KEYS = int(os.getenv("MAX_DEDUPE_KEYS", "10000"))

shutdown_requested = False


def _handle_signal(signum, frame):
    global shutdown_requested
    shutdown_requested = True


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


# ---- Checkpointing ------------------------------------------

def load_checkpoint() -> dict:
    try:
        with open(CHECKPOINT_FILE, "r") as f:
            return json.load(f)
    except Exception:
        return {"offset": 0, "dedupe": []}


def save_checkpoint(offset: int, dedupe_keys: list[str]) -> None:
    os.makedirs(os.path.dirname(CHECKPOINT_FILE), exist_ok=True)
    tmp = CHECKPOINT_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump({"offset": offset, "dedupe": dedupe_keys[-MAX_DEDUPE_KEYS:]}, f)
    os.replace(tmp, CHECKPOINT_FILE)


# ---- OTLP JSON parsing helpers ------------------------------

def _attr_map(attrs: list[dict]) -> dict:
    """
    OTLP JSON attributes look like:
      {"key":"gen_ai.usage.total_tokens","value":{"intValue":"191"}}
    or sometimes intValue is numeric depending on exporter.
    """
    out = {}
    for a in attrs or []:
        k = a.get("key")
        v = a.get("value", {})
        if "intValue" in v:
            try:
                out[k] = int(v["intValue"])
            except Exception:
                out[k] = 0
        elif "doubleValue" in v:
            out[k] = float(v["doubleValue"])
        elif "stringValue" in v:
            out[k] = v["stringValue"]
        elif "boolValue" in v:
            out[k] = bool(v["boolValue"])
    return out


def extract_spans_from_otlp_json(obj: dict) -> list[dict]:
    """
    Expects OTLP/JSON-ish structure containing resourceSpans -> scopeSpans -> spans.
    Returns normalized spans:
      {"trace_id": "...", "span_id":"...", "name":"...", "start_nano":..., "end_nano":..., "attrs":{...}}
    """
    spans_out = []

    # Some exporters wrap in {"resourceSpans":[...]} and some use {"resource_spans":[...]}.
    resource_spans = obj.get("resourceSpans") or obj.get("resource_spans") or []
    for rs in resource_spans:
        scope_spans = rs.get("scopeSpans") or rs.get("scope_spans") or []
        for ss in scope_spans:
            for sp in ss.get("spans", []) or []:
                spans_out.append({
                    "trace_id": sp.get("traceId") or sp.get("trace_id"),
                    "span_id": sp.get("spanId") or sp.get("span_id"),
                    "parent_id": sp.get("parentSpanId") or sp.get("parent_span_id"),
                    "name": sp.get("name"),
                    "start_nano": int(sp.get("startTimeUnixNano") or sp.get("start_time_unix_nano") or 0),
                    "end_nano": int(sp.get("endTimeUnixNano") or sp.get("end_time_unix_nano") or 0),
                    "attrs": _attr_map(sp.get("attributes", [])),
                    "status": (sp.get("status") or {}),
                })

    return spans_out


def nanos_to_iso(nanos: int) -> str | None:
    if not nanos:
        return None
    dt = datetime.fromtimestamp(nanos / 1_000_000_000, tz=timezone.utc)
    return dt.isoformat().replace("+00:00", "Z")


# ---- Revenium mapping ---------------------------------------

def build_payload(span: dict, agent_name: str | None = None) -> dict:
    attrs = span["attrs"]

    def a(*keys, default=None):
        for k in keys:
            if k in attrs and attrs[k] is not None:
                return attrs[k]
        return default

    input_tokens = int(a("gen_ai.usage.input_tokens", "tokens.prompt", default=0) or 0)
    output_tokens = int(a("gen_ai.usage.output_tokens", "tokens.completion", default=0) or 0)
    total_tokens = int(a("gen_ai.usage.total_tokens", "tokens.total", default=input_tokens + output_tokens) or 0)

    model = a("llm.model.name", "model", default="unknown-model")
    provider = a("llm.model.type", "type", default="OpenAI")

    op_type = "CHAT"
    url = a("url.full", default="")
    if "/embeddings" in (url or ""):
        op_type = "EMBED"

    stop_reason = "END"
    # if status has code != 0, treat as error (best-effort)
    status_code = (span.get("status") or {}).get("code")
    if status_code not in (None, 0, "STATUS_CODE_UNSET"):
        stop_reason = "ERROR"

    trace_id = span.get("trace_id")
    span_id = span.get("span_id") or str(uuid.uuid4())

    request_time = nanos_to_iso(span["start_nano"])
    response_time = nanos_to_iso(span["end_nano"])
    duration_ms = int((span["end_nano"] - span["start_nano"]) / 1_000_000) if span["end_nano"] and span[
        "start_nano"] else None

    payload = {
        "stopReason": stop_reason,
        "costType": "AI",
        "isStreamed": True,
        "taskType": a("tool.name", default=None),
        "agent": agent_name or a("agent.name", default="unknown-agent"),
        "operationType": op_type,
        "operationSubtype": a("tool.name", default=None),
        "inputTokenCount": input_tokens,
        "outputTokenCount": output_tokens,
        "reasoningTokenCount": 0,
        "cacheCreationTokenCount": 0,
        "cacheReadTokenCount": 0,
        "totalTokenCount": total_tokens,
        "organizationId": ORG_ID,
        "productId": PRODUCT_ID,
        "model": model,
        "provider": provider,
        "transactionId": span_id,
        "traceId": trace_id,
        "parentId": span.get("parent_id"),
        "requestTime": request_time,
        "responseTime": response_time,
        "completionStartTime": response_time,
        "requestDuration": duration_ms,
        "timeToFirstToken": 0,
    }
    return {k: v for k, v in payload.items() if v is not None}


def post_to_revenium(payload: dict) -> bool:
    if not REVENIUM_API_KEY:
        raise RuntimeError("REVENIUM_METERING_API_KEY is not set")

    r = requests.post(
        REVENIUM_API_URL,
        headers={
            "x-api-key": REVENIUM_API_KEY,
            "accept": "application/json",
            "content-type": "application/json",
        },
        json=payload,
        timeout=5,
    )
    if not r.ok:
        print(f"[Revenium] ERROR {r.status_code}: {r.text}")
        return False
    print(f"[Revenium] OK totalTokenCount={payload.get('totalTokenCount')}")
    return True


# ---- Main tail loop -----------------------------------------

def main():
    cp = load_checkpoint()
    offset = int(cp.get("offset", 0))
    dedupe = list(cp.get("dedupe", []))
    dedupe_set = set(dedupe)

    print(f"[bridge] starting. file={TRACE_FILE} offset={offset} dedupe={len(dedupe_set)}")

    while not shutdown_requested:
        try:
            if not os.path.exists(TRACE_FILE):
                time.sleep(POLL_INTERVAL_SECONDS)
                continue

            # Handle truncation/rotation: if file shrank, reset offset
            size = os.path.getsize(TRACE_FILE)
            if offset > size:
                offset = 0

            with open(TRACE_FILE, "r", encoding="utf-8", errors="ignore") as f:
                f.seek(offset)
                chunk = f.read()
                offset = f.tell()

            if not chunk:
                time.sleep(POLL_INTERVAL_SECONDS)
                continue

            # Expect JSONL (one JSON object per line)
            for line in chunk.splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    continue

                spans = extract_spans_from_otlp_json(obj)

                # Find agent name per trace if present (AGENT span)
                agent_by_trace = {}
                for sp in spans:
                    if sp["attrs"].get("openinference.span.kind") == "AGENT":
                        agent_by_trace[sp["trace_id"]] = sp["attrs"].get("agent.name")

                for sp in spans:
                    kind = sp["attrs"].get("openinference.span.kind")

                    # Only meter LLM spans to avoid double counting
                    if kind != "LLM":
                        continue

                    trace_id = sp.get("trace_id")
                    span_id = sp.get("span_id")
                    if not trace_id or not span_id:
                        continue

                    dedupe_key = f"{trace_id}:{span_id}"
                    if dedupe_key in dedupe_set:
                        continue

                    payload = build_payload(sp, agent_name=agent_by_trace.get(trace_id))
                    if post_to_revenium(payload):
                        dedupe.append(dedupe_key)
                        dedupe_set.add(dedupe_key)
                        if len(dedupe) > MAX_DEDUPE_KEYS:
                            # keep last N
                            dedupe = dedupe[-MAX_DEDUPE_KEYS:]
                            dedupe_set = set(dedupe)

            save_checkpoint(offset, dedupe)

        except Exception as e:
            print(f"[bridge] error: {e}")
            time.sleep(1.0)

    print("[bridge] shutdown requested; exiting.")


if __name__ == "__main__":
    main()
