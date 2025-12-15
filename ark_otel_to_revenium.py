import os
import re
import json
import uuid
import subprocess
import signal
import time
from datetime import datetime, timezone

import requests

REVENIUM_API_URL = "https://api.dev.hcapp.io/meter/v2/ai/completions"
REVENIUM_API_KEY = os.getenv("REVENIUM_METERING_API_KEY")  # <-- set this!
ORG_ID = os.getenv("REVENIUM_ORG_ID", "ark_poc")
PRODUCT_ID = os.getenv("REVENIUM_PRODUCT_ID")  # optional

# Daemon configuration
DAEMON_MODE = os.getenv("DAEMON_MODE", "true").lower() == "true"
POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "1"))
LOG_WINDOW = os.getenv("LOG_WINDOW", "1m")  # How far back to look for logs

# Global state for daemon mode
shutdown_requested = False
processed_spans = set()  # Track span IDs we've already sent


# --- Helpers -----------------------------------------------------------------


def signal_handler(signum, frame):
    """Handle shutdown signals gracefully."""
    global shutdown_requested
    print(f"\n[INFO] Received signal {signum}, shutting down gracefully...")
    shutdown_requested = True


def run_kubectl_logs(since: str = "10m") -> str:
    """
    Grab collector logs for the past `since` window.
    Example: since="10m" or since="1h"
    """
    cmd = [
        "kubectl",
        "logs",
        "-n",
        "observability",
        "deployment/otel-collector",
        f"--since={since}",
    ]
    out = subprocess.check_output(cmd, text=True)
    return out


def parse_spans_from_debug_logs(log_text: str):
    """
    Very rough parser for OpenTelemetry debug exporter output.

    Returns a list of span dicts:
    {
      "trace_id": "...",
      "name": "query.openai-query-...",
      "start": "2025-11-26 17:50:58.810789291 +0000 UTC",
      "end": "2025-11-26 17:50:59.69500375 +0000 UTC",
      "attributes": { "gen_ai.usage.total_tokens": 191, ... }
    }
    """
    spans = []

    current_trace_id = None
    current_span = None
    in_attributes = False

    for line in log_text.splitlines():
        line = line.rstrip()

        # Trace ID line applies to following span(s)
        m_trace = re.search(r"Trace ID\s*:\s*([0-9a-f]+)", line)
        if m_trace:
            current_trace_id = m_trace.group(1)
            continue

        # New span
        if line.strip().startswith("Span #"):
            # flush previous
            if current_span:
                spans.append(current_span)
            current_span = {
                "trace_id": current_trace_id,
                "id": None,
                "parent_id": None,
                "name": None,
                "start": None,
                "end": None,
                "status_code": None,
                "status_message": None,
                "attributes": {},
            }
            in_attributes = False
            continue

        if current_span is None:
            continue  # not inside a span yet

        # Span ID line
        if "ID             :" in line and "Parent ID" not in line and "Trace ID" not in line:
            parts = line.split(":", 1)
            if len(parts) == 2:
                current_span["id"] = parts[1].strip()
            continue

        # Parent ID line
        if "Parent ID      :" in line:
            parts = line.split(":", 1)
            if len(parts) == 2:
                parent_id = parts[1].strip()
                # Parent ID might be empty for root spans
                current_span["parent_id"] = parent_id if parent_id else None
            continue

        # Name line
        if "Name" in line and "Name           :" in line:
            # e.g. "    Name           : query.openai-query-xxxx"
            parts = line.split(":", 1)
            if len(parts) == 2:
                current_span["name"] = parts[1].strip()
            continue

        # Start / End time
        if "Start time" in line and "Start time" in line:
            parts = line.split(":", 1)
            if len(parts) == 2:
                current_span["start"] = parts[1].strip()
            continue

        if "End time" in line and "End time" in line:
            parts = line.split(":", 1)
            if len(parts) == 2:
                current_span["end"] = parts[1].strip()
            continue

        # Status code
        if "Status code" in line and "Status code" in line:
            parts = line.split(":", 1)
            if len(parts) == 2:
                current_span["status_code"] = parts[1].strip()
            continue

        # Status message
        if "Status message" in line and "Status message" in line:
            parts = line.split(":", 1)
            if len(parts) == 2:
                status_msg = parts[1].strip()
                current_span["status_message"] = status_msg if status_msg else None
            continue

        # Attributes block
        if line.strip().startswith("Attributes:"):
            in_attributes = True
            continue

        if in_attributes:
            # Check for end of attributes block - section headers or new span
            if line.strip().startswith("Events:") or line.strip().startswith("Span #"):
                in_attributes = False
                continue

            # Attribute lines look like:
            #      -> gen_ai.usage.input_tokens: Int(181)
            # Note: Some attributes span multiple lines with Str(...) content
            m_attr = re.match(r"\s*->\s*([^:]+):\s+(\w+)\((.*)\)?\s*$", line)
            if m_attr:
                key = m_attr.group(1).strip()
                type_ = m_attr.group(2).strip()
                val_raw = m_attr.group(3).strip() if m_attr.group(3) else ""

                # Check if this is a complete attribute (has closing paren)
                # For Int values, they're always single-line
                if type_ == "Int":
                    # Extract just the number, even if there's a closing paren
                    val_raw = val_raw.rstrip(')')
                    try:
                        val = int(val_raw)
                    except ValueError:
                        val = 0
                    current_span["attributes"][key] = val
                elif line.rstrip().endswith(')'):
                    # Single-line string attribute - remove trailing paren
                    val = val_raw.rstrip(')')
                    current_span["attributes"][key] = val
                # else: multi-line string attribute, skip for now (we don't need them for metering)
            # else: continuation line of multi-line attribute, just skip and keep parsing

    # flush last span
    if current_span:
        spans.append(current_span)

    return spans


def to_iso8601(otel_time_str: str | None) -> str | None:
    """
    The debug exporter prints times like:
    "2025-11-26 17:50:58.810789291 +0000 UTC"
    We'll parse this very loosely and convert to ISO.
    """
    if not otel_time_str:
        return None
    # Take the first two components (date and time with fractional seconds)
    # ignore timezone for POC; force UTC
    parts = otel_time_str.split()
    if len(parts) < 2:
        return None
    dt_str = f"{parts[0]} {parts[1]}"
    # Trim nanoseconds to microseconds (Python's datetime limit)
    if "." in dt_str:
        date_part, time_part = dt_str.split()
        t_main, frac = time_part.split(".")
        frac = (frac + "000000")[:6]  # pad and truncate to 6 digits
        dt_str = f"{date_part} {t_main}.{frac}"
        fmt = "%Y-%m-%d %H:%M:%S.%f"
    else:
        fmt = "%Y-%m-%d %H:%M:%S"

    try:
        dt = datetime.strptime(dt_str, fmt).replace(tzinfo=timezone.utc)
        return dt.isoformat().replace("+00:00", "Z")
    except Exception:
        return None


def determine_operation_type(span: dict) -> str:
    """Determine the operation type based on span attributes."""
    attrs = span["attributes"]
    span_kind = attrs.get("openinference.span.kind", "")
    span_name = span.get("name", "")

    # Check URL for API endpoints
    url = attrs.get("url.full", "")

    if "/embeddings" in url or "embed" in span_name.lower():
        return "EMBED"
    elif "/chat/completions" in url or span_kind == "LLM":
        return "CHAT"
    elif "/completions" in url:
        return "GENERATE"
    elif "/moderations" in url:
        return "MODERATION"
    elif "vision" in span_name.lower() or "image" in span_name.lower():
        return "VISION"
    elif "classify" in span_name.lower():
        return "CLASSIFY"
    elif "summarize" in span_name.lower() or "summary" in span_name.lower():
        return "SUMMARIZE"
    elif "translate" in span_name.lower():
        return "TRANSLATE"
    elif "rerank" in span_name.lower():
        return "RERANK"
    elif "search" in span_name.lower():
        return "SEARCH"
    elif span_kind == "TOOL" or "tool" in span_name.lower():
        return "TOOL_CALL"
    elif span_kind == "AGENT":
        return "CHAT"  # Agents typically do chat-like interactions
    elif span_kind == "CHAIN":
        return "CHAT"  # Chains typically orchestrate chat interactions
    else:
        return "OTHER"


def build_revenium_payload(span: dict, agent_name_override: str = None) -> dict:
    """Build payload from a single span."""
    attrs = span["attributes"]

    def a(key, *fallback_keys, default=None):
        """Check span attrs with fallback keys."""
        if key in attrs:
            return attrs[key]
        for fb_key in fallback_keys:
            if fb_key in attrs:
                return attrs[fb_key]
        return default

    # token counts
    input_tokens = a("gen_ai.usage.input_tokens", "tokens.prompt", default=0) or 0
    output_tokens = a("gen_ai.usage.output_tokens", "tokens.completion", default=0) or 0
    total_tokens = a("gen_ai.usage.total_tokens", "tokens.total", default=input_tokens + output_tokens) or 0

    # identifiers
    model = a("llm.model.name", "model", default="unknown-model")
    provider = a("llm.model.type", "type", default="OpenAI")

    # Use agent name from trace-level AGENT span if available, otherwise fall back to span attributes
    if agent_name_override:
        agent = agent_name_override
    else:
        agent = a("agent.name", "component", "service.name", default="unknown-agent")

    # Determine operation type
    operation_type = determine_operation_type(span)

    # Get operation subtype from tool.name if available
    operation_subtype = a("tool.name")

    # Determine stop reason based on status code
    status_code = span.get("status_code", "").strip()
    if status_code and status_code.lower() in ["error", "failed"]:
        stop_reason = "ERROR"
    else:
        stop_reason = "END"

    # Use span ID for transactionId and trace ID for traceId
    span_id = span.get("id") or str(uuid.uuid4())
    trace_id = span.get("trace_id")
    parent_id = span.get("parent_id")

    request_time = to_iso8601(span.get("start"))
    response_time = to_iso8601(span.get("end"))

    # crude duration: we won't compute ms exactly from strings; POC only
    request_duration_ms = None

    payload = {
        "stopReason": stop_reason,
        "costType": "AI",
        "isStreamed": True,
        "taskType": operation_subtype,
        "agent": agent,
        "operationType": operation_type,
        "operationSubtype": operation_subtype,
        "inputTokenCount": int(input_tokens),
        "outputTokenCount": int(output_tokens),
        "reasoningTokenCount": 0,
        "cacheCreationTokenCount": 0,
        "cacheReadTokenCount": 0,
        "totalTokenCount": int(total_tokens),
        "organizationId": ORG_ID,
        "productId": PRODUCT_ID,
        "model": model,
        "transactionId": span_id,
        "traceId": trace_id,
        "parentId": parent_id,
        "responseTime": response_time,
        "requestDuration": request_duration_ms,
        "provider": provider,
        "requestTime": request_time,
        "completionStartTime": response_time,
        "timeToFirstToken": 0,
    }

    # drop Nones
    return {k: v for k, v in payload.items() if v is not None}


def send_to_revenium(payload: dict) -> bool:
    """Send payload to Revenium API. Returns True on success, False on failure."""
    if not REVENIUM_API_KEY:
        raise RuntimeError("REVENIUM_METERING_API_KEY env var is not set")

    try:
        resp = requests.post(
            REVENIUM_API_URL,
            headers={
                "x-api-key": REVENIUM_API_KEY,
                "accept": "application/json",
                "content-type": "application/json",
            },
            json=payload,
            timeout=5,
        )
        if not resp.ok:
            print(f"[Revenium] ERROR {resp.status_code}: {resp.text}")
            return False
        else:
            print(f"[Revenium] OK: totalTokenCount={payload.get('totalTokenCount')}")
            return True
    except Exception as e:
        print(f"[Revenium] Exception while sending: {e}")
        return False


def process_logs_once(log_window: str = "10m") -> int:
    """
    Process logs once and return the count of new spans sent to Revenium.
    Tracks already-processed spans to avoid duplicates.
    Sends one event per span to allow Revenium to correlate spans by traceId.
    """
    global processed_spans

    try:
        logs = run_kubectl_logs(since=log_window)
    except Exception as e:
        print(f"[ERROR] Failed to fetch kubectl logs: {e}")
        return 0

    spans = parse_spans_from_debug_logs(logs)

    # Group spans by trace ID to find agent name
    traces = {}
    for span in spans:
        trace_id = span.get("trace_id")
        if trace_id:
            if trace_id not in traces:
                traces[trace_id] = []
            traces[trace_id].append(span)

    sent_count = 0

    # Process each trace
    for trace_id, trace_spans in traces.items():
        # Find the agent name from the AGENT span in this trace
        agent_name = None
        for span in trace_spans:
            if span["attributes"].get("openinference.span.kind") == "AGENT":
                agent_name = span["attributes"].get("agent.name")
                break

        # Process each span in the trace
        for span in trace_spans:
            span_id = span.get("id")

            # Skip if no span ID (shouldn't happen but be defensive)
            if not span_id:
                continue

            # Skip spans without openinference.span.kind attribute
            span_kind = span["attributes"].get("openinference.span.kind")
            if not span_kind:
                continue

            # Skip CHAIN spans to avoid double-counting tokens
            # (CHAIN spans aggregate token counts from their child LLM spans)
            if span_kind == "CHAIN":
                continue

            # Skip AGENT spans
            if span_kind == "AGENT":
                continue

            # Skip if we've already processed this span
            if span_id in processed_spans:
                continue

            # Build and send payload for this span
            payload = build_revenium_payload(span, agent_name_override=agent_name)
            print(f"[DEBUG] Sending payload for span {span_id} (trace {span.get('trace_id')}):")
            print(json.dumps(payload, indent=2))

            if send_to_revenium(payload):
                processed_spans.add(span_id)
                sent_count += 1

    # Limit the size of processed_spans to avoid memory growth
    # Keep only the last 10000 span IDs
    if len(processed_spans) > 10000:
        # Convert to list, keep last 5000, convert back to set
        processed_spans = set(list(processed_spans)[-5000:])

    return sent_count


def main():
    # Set up signal handlers for graceful shutdown
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    print(f"[INFO] Starting OTEL to Revenium bridge")
    print(f"[INFO] Daemon mode: {DAEMON_MODE}")
    print(f"[INFO] Poll interval: {POLL_INTERVAL_SECONDS}s")
    print(f"[INFO] Log window: {LOG_WINDOW}")
    print(f"[INFO] Organization ID: {ORG_ID}")
    print(f"[INFO] Product ID: {PRODUCT_ID or 'None'}")

    if not REVENIUM_API_KEY:
        print("[ERROR] REVENIUM_METERING_API_KEY environment variable is not set!")
        return

    if DAEMON_MODE:
        print("[INFO] Running in daemon mode. Press Ctrl+C to stop.")
        iteration = 0
        while not shutdown_requested:
            iteration += 1
            # print(f"\n[INFO] Poll iteration {iteration} at {datetime.now().isoformat()}")

            sent_count = process_logs_once(LOG_WINDOW)
            # print(f"[INFO] Sent {sent_count} new completion(s) to Revenium")

            # Sleep with interruptible checks
            for _ in range(POLL_INTERVAL_SECONDS):
                if shutdown_requested:
                    break
                time.sleep(1)

        print("[INFO] Shutdown complete")
    else:
        print("[INFO] Running in one-shot mode")
        sent_count = process_logs_once("10m")
        print(f"[INFO] Sent {sent_count} completion(s) to Revenium")


if __name__ == "__main__":
    main()
