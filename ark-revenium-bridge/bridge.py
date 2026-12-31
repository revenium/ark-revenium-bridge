import os
import json
import math
import socket
import ssl
import sys
import threading
import time
import uuid
import signal
from collections import Counter
from collections.abc import Iterator
from contextlib import nullcontext, redirect_stdout
from datetime import datetime, timezone
from http.client import BadStatusLine, RemoteDisconnected
from itertools import islice
import requests
import urllib3

# ---- Config -------------------------------------------------

REVENIUM_API_URL = os.getenv("REVENIUM_API_URL", "https://api.revenium.ai/meter/v2/ai/completions")
REVENIUM_API_KEY = os.getenv("REVENIUM_METERING_API_KEY", "").strip()
ORG_ID = os.getenv("REVENIUM_ORG_ID", "ark_poc")
PRODUCT_ID = os.getenv("REVENIUM_PRODUCT_ID")  # optional
APPLICATION_NAME = os.getenv("REVENIUM_APPLICATION_NAME", "ark")

TRACE_FILE = os.getenv("OTEL_TRACE_FILE", "/var/log/otel/ark-traces.jsonl")
CHECKPOINT_FILE = os.getenv("CHECKPOINT_FILE", "/var/lib/bridge/checkpoint.json")

POLL_INTERVAL_SECONDS = float(os.getenv("POLL_INTERVAL_SECONDS", "0.5"))
MAX_DEDUPE_KEYS = int(os.getenv("MAX_DEDUPE_KEYS", "10000"))

# Maximum characters for input/output text logging
MAX_TEXT_LENGTH = 500

REFUSALS_BEFORE_GIVING_UP = 3
FAILED_ANSWERS_BEFORE_GIVING_UP = 60
NEVER_GIVE_UP = math.inf
FIRST_RETRY_DELAY_SECONDS = POLL_INTERVAL_SECONDS or 0.1
LONGEST_RETRY_DELAY_SECONDS = 60
# Several times the 10 s limit on each wait, so an address with a few unanswering IPs still counts as unreachable.
LONGEST_TRY_SECONDS = 60
LOOKUP_CHECK_SECONDS = 1
STATUSES_NOT_ABOUT_THE_RECORD = {401, 403, 404, 408, 429}
PROXY_COULD_NOT_CONNECT = "Tunnel connection failed"

shutdown_requested = False


def _handle_signal(signum, frame):
    global shutdown_requested
    shutdown_requested = True


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


# Not an Exception, so that no handler inside the HTTP libraries can swallow or rename it.
class TryTookTooLong(BaseException):
    pass


def _end_the_try(signum, frame):
    raise TryTookTooLong


signal.signal(signal.SIGALRM, _end_the_try)


class LookupTookTooLong(TryTookTooLong):
    pass


system_lookup = socket.getaddrinfo


class NameLookup(threading.Thread):
    def __init__(self, question, options):
        super().__init__(daemon=True)
        self.question = question
        self.options = options
        self.finished = threading.Event()
        self.addresses = None
        self.error = None

    def run(self) -> None:
        try:
            self.addresses = system_lookup(*self.question, **self.options)
        except BaseException as e:
            self.error = e
        finally:
            self.finished.set()


def look_up_within_the_limit(*question, **options):
    lookup = NameLookup(question, options)
    try:
        try:
            lookup.start()
        except RuntimeError as e:
            raise OSError(str(e)) from e
        # Wakes often: a signal the system hands to the other thread does not interrupt this wait.
        while not lookup.finished.wait(LOOKUP_CHECK_SECONDS):
            pass
    except TryTookTooLong:
        raise LookupTookTooLong
    if lookup.error is not None:
        raise lookup.error
    return lookup.addresses


socket.getaddrinfo = look_up_within_the_limit


# ---- Provider Normalization ---------------------------------

# Map common provider strings to Revenium enum values
PROVIDER_MAP = {
    "openai": "OPEN_AI",
    "open_ai": "OPEN_AI",
    "anthropic": "ANTHROPIC",
    "claude": "ANTHROPIC",
    "google": "GOOGLE",
    "gemini": "GOOGLE",
    "vertex": "GOOGLE",
    "azure": "AZURE",
    "azure_openai": "AZURE",
    "cohere": "COHERE",
    "mistral": "MISTRAL",
    "aws": "AWS",
    "bedrock": "AWS",
    "amazon": "AWS",
    "huggingface": "HUGGING_FACE",
    "hugging_face": "HUGGING_FACE",
    "replicate": "REPLICATE",
    "together": "TOGETHER",
    "togetherai": "TOGETHER",
    "groq": "GROQ",
    "fireworks": "FIREWORKS",
    "perplexity": "PERPLEXITY",
    "deepseek": "DEEPSEEK",
    "ollama": "OLLAMA",
}


def normalize_provider(provider_str: str | None) -> str:
    """Normalize provider string to Revenium enum value."""
    if not provider_str:
        return "OPEN_AI"

    normalized = provider_str.lower().strip().replace("-", "_").replace(" ", "_")
    return PROVIDER_MAP.get(normalized, provider_str.upper())


# ---- Checkpointing ------------------------------------------

def load_checkpoint() -> dict:
    try:
        with open(CHECKPOINT_FILE, "r") as f:
            return json.load(f)
    except Exception:
        return {"offset": 0, "dedupe": []}


def save_checkpoint(offset: int, dedupe: dict[str, None]) -> None:
    tmp = CHECKPOINT_FILE + ".tmp"
    try:
        os.makedirs(os.path.dirname(CHECKPOINT_FILE), exist_ok=True)
        with open(tmp, "w") as f:
            json.dump({"offset": offset, "dedupe": list(dedupe)}, f)
        os.replace(tmp, CHECKPOINT_FILE)
    except OSError as e:
        print(f"[bridge] Could not save the checkpoint: {e}")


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


def extract_spans_from_otlp_json(obj: dict) -> tuple[list[dict], dict]:
    """
    Expects OTLP/JSON-ish structure containing resourceSpans -> scopeSpans -> spans.
    Returns:
      - List of normalized spans
      - Resource attributes (service.name, etc.)
    """
    spans_out = []
    resource_attrs = {}

    # Some exporters wrap in {"resourceSpans":[...]} and some use {"resource_spans":[...]}.
    resource_spans = obj.get("resourceSpans") or obj.get("resource_spans") or []
    for rs in resource_spans:
        # Extract resource-level attributes
        resource = rs.get("resource", {})
        res_attrs = _attr_map(resource.get("attributes", []))
        if res_attrs:
            resource_attrs.update(res_attrs)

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
                    "resource_attrs": res_attrs,
                })

    return spans_out, resource_attrs


def nanos_to_iso(nanos: int) -> str | None:
    if not nanos:
        return None
    dt = datetime.fromtimestamp(nanos / 1_000_000_000, tz=timezone.utc)
    return dt.isoformat().replace("+00:00", "Z")


def truncate_text(text: str | None, max_length: int = MAX_TEXT_LENGTH) -> str | None:
    """Truncate text for logging, adding ellipsis if truncated."""
    if not text:
        return None
    if len(text) <= max_length:
        return text
    return text[:max_length - 3] + "..."


# ---- Span Hierarchy Helpers ---------------------------------

def find_parent_agent(span: dict, span_lookup: dict) -> dict | None:
    """
    Walk up the parent chain to find the immediate parent AGENT span.
    Returns the agent span or None if not found.
    """
    parent_id = span.get("parent_id")
    visited = set()  # Prevent infinite loops

    while parent_id and parent_id not in visited:
        visited.add(parent_id)
        parent_span = span_lookup.get(parent_id)
        if not parent_span:
            break

        if parent_span["attrs"].get("openinference.span.kind") == "AGENT":
            return parent_span

        parent_id = parent_span.get("parent_id")

    return None


def find_parent_team(span: dict, span_lookup: dict) -> dict | None:
    """
    Walk up the parent chain to find the parent CHAIN span with team.name attribute.
    Returns the team span or None if not found.
    """
    parent_id = span.get("parent_id")
    visited = set()

    while parent_id and parent_id not in visited:
        visited.add(parent_id)
        parent_span = span_lookup.get(parent_id)
        if not parent_span:
            break

        if (parent_span["attrs"].get("openinference.span.kind") == "CHAIN" and
                parent_span["attrs"].get("team.name")):
            return parent_span

        parent_id = parent_span.get("parent_id")

    return None


def find_root_query_span(span: dict, span_lookup: dict) -> dict | None:
    """
    Walk up the parent chain to find the root query span.
    The root span typically has no parent or is the top-level query span.
    Returns the root span or None if not found.
    """
    current = span
    visited = set()
    root_candidate = span

    while current:
        span_id = current.get("span_id")
        if span_id in visited:
            break
        visited.add(span_id)

        # Check if this looks like a root query span
        if current["attrs"].get("query.name") and current.get("name", "").startswith("query."):
            root_candidate = current

        parent_id = current.get("parent_id")
        if not parent_id:
            break

        parent_span = span_lookup.get(parent_id)
        if not parent_span:
            break

        current = parent_span
        root_candidate = current

    return root_candidate


def find_session_id(span: dict, span_lookup: dict) -> str | None:
    """
    Walk up the parent chain to find session.id attribute.
    Usually on the root query span.
    """
    parent_id = span.get("parent_id")
    visited = set()

    # First check the span itself
    if span["attrs"].get("session.id"):
        return span["attrs"].get("session.id")

    while parent_id and parent_id not in visited:
        visited.add(parent_id)
        parent_span = span_lookup.get(parent_id)
        if not parent_span:
            break

        session_id = parent_span["attrs"].get("session.id")
        if session_id:
            return session_id

        parent_id = parent_span.get("parent_id")

    return None


def extract_message_content(attrs: dict, prefix: str) -> str | None:
    """
    Extract message content from numbered message attributes.
    E.g., llm.input_messages.0.message.content, llm.input_messages.1.message.content, etc.
    """
    messages = []
    i = 0
    while True:
        content_key = f"{prefix}.{i}.message.content"
        role_key = f"{prefix}.{i}.message.role"

        content = attrs.get(content_key)
        if content is None:
            break

        role = attrs.get(role_key, "unknown")
        messages.append(f"[{role}]: {content}")
        i += 1

    if not messages:
        return None

    return "\n".join(messages)


def extract_messages_as_json(attrs: dict, prefix: str) -> list[dict] | None:
    """
    Extract messages as JSON array structure for Revenium's new prompt capture fields.
    Returns list of dicts with 'role' and 'content' keys.
    """
    messages = []
    i = 0
    while True:
        content_key = f"{prefix}.{i}.message.content"
        role_key = f"{prefix}.{i}.message.role"

        content = attrs.get(content_key)
        if content is None:
            break

        role = attrs.get(role_key, "user")
        messages.append({
            "role": role,
            "content": content
        })
        i += 1

    return messages if messages else None


def extract_system_prompt(attrs: dict, prefix: str = "llm.input_messages") -> str | None:
    """
    Extract the system prompt from input messages (messages with role='system').
    Returns the content of the first system message found.
    """
    i = 0
    while True:
        role_key = f"{prefix}.{i}.message.role"
        content_key = f"{prefix}.{i}.message.content"

        role = attrs.get(role_key)
        if role is None:
            break

        if role == "system":
            return attrs.get(content_key)

        i += 1

    return None


def detect_streaming(span: dict, span_lookup: dict) -> bool:
    """
    Attempt to detect if the request was streamed.
    Look for indicators in span attributes or related HTTP spans.
    """
    attrs = span["attrs"]

    # Check for explicit streaming attribute
    if "stream" in attrs:
        return bool(attrs["stream"])

    # Check for streaming-related attributes
    if attrs.get("llm.is_streaming"):
        return True

    # Look at HTTP child spans for streaming indicators
    # (This is a heuristic - multiple HTTP send events might indicate streaming)
    # For now, default to False since we can't reliably detect it
    return False


def map_stop_reason(span: dict) -> str:
    """
    Map span status and attributes to Revenium stop reason.
    Valid values: END, MAX_TOKENS, ERROR, FUNCTION_CALL, CANCELLED, SAFETY, OTHER
    """
    status = span.get("status", {})
    status_code = status.get("code")
    attrs = span["attrs"]

    # Check for error status
    if status_code in (2, "STATUS_CODE_ERROR"):
        return "ERROR"

    # Check for function/tool calls in output
    # Look for tool_calls in output messages
    for key in attrs:
        if "tool_call" in key.lower() or "function_call" in key.lower():
            return "FUNCTION_CALL"

    # Check output message for stop reason hints
    output_content = attrs.get("llm.output_messages.0.message.content", "")

    # Check for max tokens indicators (this is heuristic)
    if attrs.get("gen_ai.finish_reason") == "length":
        return "MAX_TOKENS"
    if attrs.get("finish_reason") == "length":
        return "MAX_TOKENS"

    # Check for content filtering/safety
    if attrs.get("gen_ai.finish_reason") == "content_filter":
        return "SAFETY"
    if attrs.get("finish_reason") == "content_filter":
        return "SAFETY"

    # Default to END for successful completions
    return "END"


# ---- Revenium mapping ---------------------------------------

def build_payload(
        span: dict,
        span_lookup: dict,
        resource_attrs: dict
) -> dict:
    """
    Build Revenium metering payload from an LLM span.
    Uses span hierarchy to correctly attribute agent, team, and session.
    """
    attrs = span["attrs"]

    def a(*keys, default=None):
        for k in keys:
            if k in attrs and attrs[k] is not None:
                return attrs[k]
        return default

    # Token counts
    input_tokens = int(a("gen_ai.usage.input_tokens", "tokens.prompt", default=0) or 0)
    output_tokens = int(a("gen_ai.usage.output_tokens", "tokens.completion", default=0) or 0)
    total_tokens = int(a("gen_ai.usage.total_tokens", "tokens.total", default=input_tokens + output_tokens) or 0)

    # Model and provider
    model = a("llm.model.name", "model", default="unknown-model")
    raw_provider = a("llm.model.type", "type", default="openai")
    provider = normalize_provider(raw_provider)

    # Operation type
    op_type = "CHAT"
    url = a("url.full", default="")
    if "/embeddings" in (url or ""):
        op_type = "EMBED"

    # Stop reason
    stop_reason = map_stop_reason(span)

    # IDs
    trace_id = span.get("trace_id")
    span_id = span.get("span_id") or str(uuid.uuid4())

    # Timestamps
    request_time = nanos_to_iso(span["start_nano"])
    response_time = nanos_to_iso(span["end_nano"])
    duration_ms = None
    if span["end_nano"] and span["start_nano"]:
        duration_ms = int((span["end_nano"] - span["start_nano"]) / 1_000_000)

    # Find parent agent by walking hierarchy
    agent_name = "unknown-agent"
    parent_agent = find_parent_agent(span, span_lookup)
    if parent_agent:
        agent_name = parent_agent["attrs"].get("agent.name", "unknown-agent")
        print(f"[bridge] LLM span {span_id} attributed to agent '{agent_name}' (from parent {parent_agent.get('span_id')})")
    else:
        print(f"[bridge] LLM span {span_id} has no parent agent span")

    # Find parent team by walking hierarchy
    team_name = None
    parent_team = find_parent_team(span, span_lookup)
    if parent_team:
        team_name = parent_team["attrs"].get("team.name")
        print(f"[bridge] LLM span {span_id} belongs to team '{team_name}'")

    # Find root query span for parent transaction ID
    parent_transaction_id = span.get("parent_id")  # Default to immediate parent
    root_query = find_root_query_span(span, span_lookup)
    if root_query and root_query.get("span_id") != span_id:
        parent_transaction_id = root_query.get("span_id")
        print(f"[bridge] LLM span {span_id} using root query span {parent_transaction_id} as parent transaction")

    # Find session ID (user identifier)
    session_id = find_session_id(span, span_lookup)

    # Extract query name for trace naming
    query_name = a("query.name")
    trace_name = None
    trace_type = None
    if query_name:
        trace_name = query_name
        trace_type = "multi_agent_query"  # or derive from team strategy

    # Detect streaming
    is_streamed = detect_streaming(span, span_lookup)

    # Extract input/output text (truncated for logging/backward compatibility)
    input_text = truncate_text(extract_message_content(attrs, "llm.input_messages"))
    output_text = truncate_text(extract_message_content(attrs, "llm.output_messages"))

    # Extract full messages for new prompt capture fields
    input_messages_json = extract_messages_as_json(attrs, "llm.input_messages")
    output_messages_json = extract_messages_as_json(attrs, "llm.output_messages")

    # Extract system prompt
    system_prompt = extract_system_prompt(attrs)

    # Track if prompts were truncated
    prompts_truncated = False
    if input_text and extract_message_content(attrs, "llm.input_messages"):
        original_input = extract_message_content(attrs, "llm.input_messages")
        if len(original_input) > MAX_TEXT_LENGTH:
            prompts_truncated = True
    if output_text and extract_message_content(attrs, "llm.output_messages"):
        original_output = extract_message_content(attrs, "llm.output_messages")
        if len(original_output) > MAX_TEXT_LENGTH:
            prompts_truncated = True

    # Get service/application name from resource attributes
    service_name = resource_attrs.get("service.name") or span.get("resource_attrs", {}).get("service.name")
    application_name = service_name or APPLICATION_NAME

    # Build subscriber info if we have session ID
    subscriber = None
    if session_id:
        subscriber = {
            "userId": session_id,
            # Could add more subscriber fields if available
        }

    payload = {
        # Required fields
        "model": model,
        "provider": provider,
        "requestTime": request_time,
        "responseTime": response_time,
        "requestDuration": duration_ms,

        # Token counts
        "inputTokenCount": input_tokens,
        "outputTokenCount": output_tokens,
        "totalTokenCount": total_tokens,
        "reasoningTokenCount": 0,
        "cacheCreationTokenCount": 0,
        "cacheReadTokenCount": 0,

        # Operation details
        "operationType": op_type,
        "operationSubtype": a("tool.name", default=None),
        "costType": "AI",
        "stopReason": stop_reason,
        "isStreamed": is_streamed,
        "billingUnit": "PER_TOKEN",

        # Agent and team attribution
        "agent": agent_name,
        "squadId": team_name,
        "taskType": a("tool.name", default=None),

        # Organization and product
        "organizationId": ORG_ID,
        "productId": PRODUCT_ID,
        "applicationName": application_name,

        # Transaction hierarchy
        "transactionId": span_id,
        "traceId": trace_id,
        "parentTransactionId": parent_transaction_id,

        # Trace naming
        "traceName": trace_name,
        "traceType": trace_type,

        # Subscriber/user info
        "subscriber": subscriber,

        # Timing
        "completionStartTime": response_time,
        "timeToFirstToken": 0,

        # Optional text content (for debugging/analytics - backward compatibility)
        "inputText": input_text,
        "outputText": output_text,

        # New prompt capture fields
        "systemPrompt": system_prompt,
        "inputMessages": json.dumps(input_messages_json) if input_messages_json else None,
        "outputResponse": json.dumps(output_messages_json) if output_messages_json else None,
        "promptsTruncated": prompts_truncated,
    }

    # Remove None values
    return {k: v for k, v in payload.items() if v is not None}


def refuse_characters_no_header_can_carry(api_key: str) -> None:
    for position, character in enumerate(api_key, start=1):
        if not "!" <= character <= "~":
            raise SystemExit(
                f"[bridge] ERROR: REVENIUM_METERING_API_KEY contains U+{ord(character):04X} at position {position}; "
                "a key holds only visible ASCII characters. Usage is not being recorded."
            )


class SendFailed(Exception):
    def __init__(self, tries_allowed: float):
        super().__init__(tries_allowed)
        self.tries_allowed = tries_allowed


def service_could_not_be_reached(error: requests.exceptions.RequestException) -> bool:
    if isinstance(error, (
        requests.exceptions.MissingSchema,
        requests.exceptions.InvalidSchema,
        requests.exceptions.InvalidURL,
    )):
        return True

    cause = error.args[0] if error.args else None
    if not isinstance(cause, urllib3.exceptions.MaxRetryError):
        return False

    reason = cause.reason
    if isinstance(reason, urllib3.exceptions.ProxyError):
        reason = reason.original_error
    if isinstance(reason, urllib3.exceptions.SSLError):
        return isinstance(reason.args[0], ssl.SSLCertVerificationError)
    if isinstance(reason, (urllib3.exceptions.NewConnectionError, urllib3.exceptions.ConnectTimeoutError)):
        return True
    return str(reason).startswith(PROXY_COULD_NOT_CONNECT)


def tries_allowed_after_status(status: int) -> int:
    if status in STATUSES_NOT_ABOUT_THE_RECORD or status >= 500:
        return FAILED_ANSWERS_BEFORE_GIVING_UP
    return REFUSALS_BEFORE_GIVING_UP


def answer_has_no_usable_status(error: requests.exceptions.RequestException) -> bool:
    cause = error.args[0] if error.args else None
    if isinstance(cause, urllib3.exceptions.MaxRetryError):
        cause = cause.reason
    if not isinstance(cause, (urllib3.exceptions.ProtocolError, urllib3.exceptions.ProxyError)):
        return False
    reason = cause.args[-1]
    return isinstance(reason, BadStatusLine) and not isinstance(reason, RemoteDisconnected)


def unreadable_answer(error: Exception) -> str:
    return f"the answer cannot be read ({type(error).__name__})"


def text_of_failed_answer(answer: requests.Response) -> str:
    try:
        return answer.text
    except (Exception, TryTookTooLong) as e:
        return unreadable_answer(e)


def was_recorded(answer: requests.Response) -> bool:
    return 200 <= answer.status_code < 300


class SessionThatFollowsNoRedirect(requests.Session):
    # allow_redirects=False still parses the new address, which can raise before the status is seen.
    def get_redirect_target(self, resp: requests.Response) -> None:
        return None


def post_to_revenium(payload: dict, is_retry: bool) -> None:
    try:
        # Repeats, in case the first alarm lands where Python discards exceptions, such as a finalizer.
        signal.setitimer(signal.ITIMER_REAL, LONGEST_TRY_SECONDS, LONGEST_TRY_SECONDS)
        send_to_revenium(payload, is_retry)
    except SendFailed:
        raise
    except (Exception, TryTookTooLong) as e:
        print(f"[Revenium] Request failed transactionId={payload['transactionId']} ({type(e).__name__})")
        raise SendFailed(NEVER_GIVE_UP if isinstance(e, LookupTookTooLong) else FAILED_ANSWERS_BEFORE_GIVING_UP)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)


def send_to_revenium(payload: dict, is_retry: bool) -> None:
    if not REVENIUM_API_KEY:
        print("[bridge] REVENIUM_METERING_API_KEY is not set: usage is not being recorded.")
        raise SendFailed(NEVER_GIVE_UP)

    transaction_id = payload["transactionId"]

    def print_request_failure(error: Exception) -> None:
        detail = "" if is_retry else f": {error}"
        print(f"[Revenium] Request failed transactionId={transaction_id} ({type(error).__name__}){detail}")

    try:
        if not is_retry:
            print(f"[Revenium] Sending payload: {json.dumps(payload, indent=2)}")

        with SessionThatFollowsNoRedirect() as session, session.post(
            REVENIUM_API_URL,
            headers={
                "x-api-key": REVENIUM_API_KEY,
                "accept": "application/json",
                "content-type": "application/json",
            },
            json=payload,
            timeout=10,
            stream=True,
        ) as r:
            if not was_recorded(r):
                detail = "" if is_retry else f": {text_of_failed_answer(r)}"
                print(f"[Revenium] ERROR {r.status_code} transactionId={transaction_id}{detail}")
                raise SendFailed(tries_allowed_after_status(r.status_code))
    except requests.exceptions.InvalidJSONError as e:
        print_request_failure(e)
        raise SendFailed(REFUSALS_BEFORE_GIVING_UP)
    except requests.exceptions.RequestException as e:
        if answer_has_no_usable_status(e):
            print(f"[Revenium] Request failed transactionId={transaction_id}: {unreadable_answer(e)}")
            raise SendFailed(REFUSALS_BEFORE_GIVING_UP)
        print_request_failure(e)
        raise SendFailed(NEVER_GIVE_UP if service_could_not_be_reached(e) else FAILED_ANSWERS_BEFORE_GIVING_UP)

    print(f"[Revenium] OK transactionId={transaction_id} agent={payload.get('agent')} tokens={payload.get('totalTokenCount')}")


# ---- Main tail loop -----------------------------------------

class HeldRecord:
    def __init__(self):
        self.release()

    def release(self) -> None:
        self.key = None
        self.failures = Counter()
        self.delay = FIRST_RETRY_DELAY_SECONDS
        self.next_delay = FIRST_RETRY_DELAY_SECONDS
        self.next_try = 0.0

    def is_waiting(self) -> bool:
        return self.key is not None and time.monotonic() < self.next_try

    def try_again_later(self, key: str, tries_allowed: float) -> bool:
        self.key = key
        self.failures[tries_allowed] += 1
        if self.failures[tries_allowed] >= tries_allowed:
            return False

        if tries_allowed == REFUSALS_BEFORE_GIVING_UP:
            self.delay = FIRST_RETRY_DELAY_SECONDS
        else:
            self.delay = self.next_delay
            self.next_delay = min(self.next_delay * 2, LONGEST_RETRY_DELAY_SECONDS)
        self.next_try = time.monotonic() + self.delay
        return True


def finished_lines(offset: int) -> Iterator[tuple[str, int]]:
    with open(TRACE_FILE, "rb") as f:
        f.seek(offset)
        for raw_line in f:
            if not raw_line.endswith(b"\n"):
                return
            offset += len(raw_line)
            yield raw_line.decode("utf-8", errors="ignore"), offset


def unsent_records(line: str, dedupe: dict[str, None], is_retry: bool) -> Iterator[tuple[str, dict]]:
    if not line.strip():
        return

    try:
        spans, resource_attrs = extract_spans_from_otlp_json(json.loads(line))
        span_lookup = {sp["span_id"]: sp for sp in spans if sp["span_id"]}
        llm_spans = [sp for sp in spans if sp["attrs"].get("openinference.span.kind") == "LLM"]
    except Exception as e:
        print(f"[bridge] Skipping a line that cannot be read ({type(e).__name__}): its usage is not recorded.")
        return

    already_logged = is_retry
    if spans and not already_logged:
        print(f"[bridge] Processing batch with {len(spans)} spans")
        print(f"[bridge] Found {len(llm_spans)} LLM spans to meter")

    for sp in llm_spans:
        trace_id = sp.get("trace_id")
        span_id = sp.get("span_id")

        if not trace_id or not span_id:
            continue

        dedupe_key = f"{trace_id}:{span_id}"
        if dedupe_key in dedupe:
            if not already_logged:
                print(f"[bridge] Skipping duplicate span {span_id}")
            continue

        try:
            with redirect_stdout(None) if already_logged else nullcontext():
                payload = build_payload(sp, span_lookup, resource_attrs)
        except Exception as e:
            print(f"[bridge] Skipping span {span_id} ({type(e).__name__}): its usage is not recorded.")
            dedupe[dedupe_key] = None
            continue

        already_logged = False
        yield dedupe_key, payload


def meter_line(line: str, offset: int, dedupe: dict[str, None], held: HeldRecord) -> bool:
    for key, payload in unsent_records(line, dedupe, is_retry=held.key is not None):
        if shutdown_requested:
            return False

        if held.key not in (None, key):
            held.release()

        span_id = payload["transactionId"]
        try:
            post_to_revenium(payload, is_retry=held.key is not None)
        except SendFailed as failure:
            if held.try_again_later(key, failure.tries_allowed):
                print(
                    f"[bridge] Usage is not being recorded: span {span_id} was not accepted. "
                    f"Trying again in {held.delay:g} s."
                )
                return False
            print(f"[bridge] Giving up on span {span_id}: its usage is not recorded.")

        held.release()
        dedupe[key] = None
        save_checkpoint(offset, dedupe)

    return True


def forget_oldest_keys(dedupe: dict[str, None]) -> None:
    surplus = len(dedupe) - max(MAX_DEDUPE_KEYS, 0)
    for key in list(islice(dedupe, max(surplus, 0))):
        del dedupe[key]


def main():
    sys.stdout.reconfigure(errors="backslashreplace")
    refuse_characters_no_header_can_carry(REVENIUM_API_KEY)
    cp = load_checkpoint()
    offset = int(cp.get("offset", 0))
    dedupe = dict.fromkeys(cp.get("dedupe", []))
    held = HeldRecord()

    print(f"[bridge] Starting. file={TRACE_FILE} offset={offset} dedupe_count={len(dedupe)}")
    print(f"[bridge] Config: org={ORG_ID} product={PRODUCT_ID} api_url={REVENIUM_API_URL}")

    while not shutdown_requested:
        try:
            if not os.path.exists(TRACE_FILE):
                time.sleep(POLL_INTERVAL_SECONDS)
                continue

            # Handle truncation/rotation: if file shrank, reset offset
            size = os.path.getsize(TRACE_FILE)
            if offset > size:
                print(f"[bridge] File truncated (size={size}, offset={offset}), resetting offset")
                offset = 0
                held.release()

            if held.is_waiting():
                time.sleep(POLL_INTERVAL_SECONDS)
                continue

            lines_processed = 0
            for line, end_of_line in finished_lines(offset):
                if shutdown_requested or not meter_line(line, offset, dedupe, held):
                    break
                offset = end_of_line
                forget_oldest_keys(dedupe)
                lines_processed += 1

            if lines_processed == 0:
                time.sleep(POLL_INTERVAL_SECONDS)
                continue

            print(f"[bridge] Processed {lines_processed} OTLP batches")
            save_checkpoint(offset, dedupe)

        except Exception as e:
            print(f"[bridge] Error: {e}")
            import traceback
            traceback.print_exc()
            time.sleep(1.0)

    print("[bridge] Shutdown requested; exiting.")
    save_checkpoint(offset, dedupe)


if __name__ == "__main__":
    main()