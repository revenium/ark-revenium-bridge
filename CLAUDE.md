# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This project is an **OpenTelemetry-to-Revenium bridge** designed to meter AI/LLM token usage for the Ark platform. It consists of:

1. **Python bridge script** (`ark-revenium-bridge/bridge.py`) - Tail-reads OpenTelemetry trace files and forwards LLM usage metrics to Revenium's metering API
2. **Helm chart** (`ark-revenium-bridge/`) - Deploys a sidecar pod with both an OTEL Collector and the bridge script

### Architecture

The system operates as a **sidecar pattern**:
- **OTEL Collector container**: Receives OTLP traces over HTTP (port 4318), batches them, and exports to a local JSONL file (`/var/log/otel/ark-traces.jsonl`)
- **Bridge container**: Continuously tail-reads the JSONL file, extracts LLM spans, transforms them to Revenium's API format, and posts metering data

The two containers share a volume (`otel-spool`) for the trace file, and the bridge maintains checkpointing state in `/var/lib/bridge/checkpoint.json` to avoid duplicate processing across restarts.

## Development Commands

### Python Bridge

```bash
# Run locally (requires Python 3.11+)
python ark-revenium-bridge/bridge.py

# Install dependencies (only 'requests' is required)
pip install requests

# Environment variables for local testing:
export REVENIUM_API_URL="https://api.dev.hcapp.io/meter/v2/ai/completions"
export REVENIUM_METERING_API_KEY="your-api-key"
export REVENIUM_ORG_ID="ark_poc"
export OTEL_TRACE_FILE="/path/to/ark-traces.jsonl"
export CHECKPOINT_FILE="/tmp/checkpoint.json"
```

### Docker Image

```bash
# Build the bridge image
docker build -t revenium/ark-otel-bridge:local .

# Run the container
docker run --rm \
  -e REVENIUM_METERING_API_KEY="your-key" \
  -v /path/to/traces:/var/log/otel \
  -v /path/to/checkpoint:/var/lib/bridge \
  revenium/ark-otel-bridge:local
```

### Helm Chart

```bash
# Install or upgrade the chart
helm upgrade --install ark-revenium-bridge ./ark-revenium-bridge \
  --namespace observability \
  --create-namespace \
  --set revenium.apiKey="your-api-key" \
  --set revenium.orgId="your-org-id"

# Uninstall
helm uninstall ark-revenium-bridge --namespace observability

# Template and inspect generated manifests
helm template ark-revenium-bridge ./ark-revenium-bridge

# Check deployment status
kubectl get pods -n observability
kubectl logs -n observability -l app.kubernetes.io/name=ark-revenium-bridge -c revenium-bridge
kubectl logs -n observability -l app.kubernetes.io/name=ark-revenium-bridge -c otel-collector
```

## Code Architecture

### Bridge Script (`bridge.py`)

**Core Components:**

1. **Checkpointing System** (`load_checkpoint()`, `save_checkpoint()`):
   - Tracks file offset and dedupe keys to survive restarts
   - The offset is the end of the last line whose records are all settled: accepted, given up on or skipped
   - Saved after each settled record and after each pass that finishes a line
   - Atomic writes using temp file + `os.replace()`

2. **OTLP JSON Parsing** (`extract_spans_from_otlp_json()`, `_attr_map()`):
   - Handles variations in OTLP JSON field naming (camelCase vs snake_case)
   - Extracts spans from nested `resourceSpans → scopeSpans → spans` structure
   - Normalizes span attributes into a flat dictionary

3. **Span Filtering**:
   - Only processes spans with `openinference.span.kind == "LLM"` to avoid double-counting
   - Deduplicates by `trace_id:span_id` composite key
   - Extracts agent name from AGENT-kind spans in the same trace

4. **Revenium Mapping** (`build_payload()`):
   - Maps OTLP attributes to Revenium's API schema
   - Token counts: `gen_ai.usage.{input,output,total}_tokens` → `{input,output,total}TokenCount`
   - Model info: `llm.model.name`, `llm.model.type` → `model`, `provider`
   - Operation type: Infers `CHAT` vs `EMBED` from URL path
   - Stop reason: Maps OTLP status codes to `END` or `ERROR`
   - Timing: Converts nanosecond timestamps to ISO-8601, calculates duration in milliseconds

5. **Polling Loop** (`main()`):
   - Handles file rotation (resets offset if file shrank)
   - Graceful shutdown on SIGINT/SIGTERM
   - JSONL parsing (one trace per line, read once the line is finished)
   - Sends a record again when a send fails, and holds later records until it is settled:

     | Result of a send | Tries | Pause between tries |
     |---|---|---|
     | Record refused (any 1xx, any 3xx, any other 4xx, or it cannot be written as JSON), or an answer with no usable status | 3 | One poll interval |
     | 401, 403, 404, 408, 429, any 5xx, no complete answer, or any other failure | 60 | Doubles from one poll interval, up to 60 s |
     | Service cannot be reached (no connection, no answer to the name lookup within the limit, certificate not trusted, bad address), or no key set | No limit | Doubles from one poll interval, up to 60 s |

   - One try, name lookup included, ends after 60 s
   - The status of a failed send decides its tries, even when the rest of the answer cannot be read
   - A 2xx status means recorded, whatever the rest of the answer holds
   - A redirect is never followed, so the key only goes to the configured address
   - Skips a line that cannot be read, or a single record that cannot be built, with a warning

### Helm Chart

**Key Files:**
- `values.yaml`: Configuration for collector settings, bridge settings, Revenium API credentials
- `templates/deployment.yaml`: Defines the sidecar pod with both containers and shared volumes
- `templates/configmap.yaml`: OTEL Collector configuration (OTLP receiver → batch processor → file exporter), and the bridge script config map, filled from `bridge.py` in the chart folder
- `bridge.py`: The bridge script, the only copy
- `templates/secret.yaml`: Stores Revenium API credentials as Kubernetes secrets

**Important Configuration:**
- Shared volume `otel-spool` (emptyDir) between containers for the trace file
- Bridge uses `envFrom` to load Revenium credentials from the secret
- OTEL Collector writes JSONL to `/var/log/otel/ark-traces.jsonl`
- Bridge checkpointing to `/var/lib/bridge/checkpoint.json` (emptyDir volume)

## Key Design Decisions

1. **File-based integration**: OTEL Collector exports to local file rather than direct HTTP endpoint to decouple components and provide crash resilience via checkpointing

2. **Deduplication strategy**: In-memory set of recent `trace_id:span_id` keys (max 10k) prevents duplicate metering when file is re-read after restarts. The set holds records that were sent, given up on or skipped, so correcting a key later does not bring back a record that was given up on

3. **Graceful shutdown**: Signal handling ensures checkpoint is saved before exit

4. **Tool name mapping**: The `tool.name` attribute from OTLP is mapped to both `taskType` and `operationSubtype` in Revenium payloads (see bridge.py:154-157)

5. **Error handling**: A failed send holds the bridge at that record. It is sent again, with the same transaction ID, until it is accepted or its tries are used up: 3 when it is refused, redirected or the answer makes no sense, 60 for service, key or address errors and missing answers, no limit while the service cannot be reached. The bridge then logs that the record's usage is not recorded and moves on
