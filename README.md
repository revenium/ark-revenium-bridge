# Ark Revenium Bridge

![Revenium Labs](https://img.shields.io/badge/Revenium-Labs-6f42c1?style=for-the-badge)
![Status: Beta](https://img.shields.io/badge/status-beta%20(best--effort)-f0a020?style=for-the-badge)

> ### 🧪 This is a Revenium Labs project
> **Revenium Labs** projects are field-developed, best-effort solutions. They are working,
> beta-quality software, built to solve real customer problems and shared in the open. They are
> **not** part of Revenium's officially supported products.
>
> - It works and solves a real problem, but may need adaptation to fit your exact environment.
> - It's provided as-is, without the versioned-release guarantees, SLAs, or formal support
>   that back our core products.
> - We welcome your issues, feedback, and PRs, and **we're happy to work with you** to make it
>   fit your use case. [Come talk to us on Discord](https://discord.gg/J2DbmjZ2nA).
>
> → **[What is Revenium Labs?](https://github.com/revenium/.github/blob/main/LABS.md)**

Metering bridge for the Ark platform that converts OpenTelemetry traces to Revenium metering events for AI/LLM token usage tracking and billing.

## Overview

This bridge is specifically designed for the Ark platform to meter AI/LLM usage through Revenium. It processes OpenTelemetry traces from Ark agents and tools, extracting token usage metrics and forwarding them to Revenium for billing and analytics.

**Components:**
- **Python bridge script** (`ark-revenium-bridge/bridge.py`) - Continuously monitors OTEL trace files and forwards LLM usage metrics to Revenium's API
- **Helm chart** (`ark-revenium-bridge/`) - Deploys the bridge as a Kubernetes sidecar alongside an OpenTelemetry Collector

### How It Works

```
Ark Agents/Tools → OTLP/HTTP → OTEL Collector → JSONL File → Bridge → Revenium API
                   (port 4318)                  (shared volume)        (metering)
```

1. Ark agents and tools send OTLP traces to the collector (HTTP port 4318)
2. Collector batches and exports traces to a local JSONL file
3. Bridge continuously tail-reads the file, extracts LLM spans, and posts metrics to Revenium
4. Progress is saved after each record, so a restart does not send accepted records again

The bridge specifically looks for spans with `openinference.span.kind == "LLM"` and extracts Ark-specific metadata like agent names and tool names for proper attribution in Revenium.

## Quick Start

### Local Development

**Prerequisites:**
- Python 3.11+
- Access to Ark's Revenium API endpoint and API key
- OTLP traces from Ark agents/tools

**Run the bridge:**

```bash
# Install dependencies
pip install requests

# Set required environment variables
export REVENIUM_METERING_API_KEY="your-ark-api-key"
export REVENIUM_ORG_ID="ark_poc"
export OTEL_TRACE_FILE="/path/to/ark-traces.jsonl"

# Run the bridge
python ark-revenium-bridge/bridge.py
```

### Kubernetes Deployment

**Prerequisites:**
- Kubernetes cluster with kubectl access
- Helm 3.x installed

**Deploy the sidecar:**

```bash
# Install the chart
helm upgrade --install ark-revenium-bridge ./ark-revenium-bridge \
  --namespace observability \
  --create-namespace \
  --set revenium.apiKey="your-api-key" \
  --set revenium.orgId="your-org-id"

# Check deployment status
kubectl get pods -n observability
kubectl logs -n observability -l app.kubernetes.io/name=ark-revenium-bridge -c revenium-bridge
```

## Configuration

### Environment Variables

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `REVENIUM_METERING_API_KEY` | Yes | - | API key for Revenium authentication |
| `REVENIUM_API_URL` | No | `https://api.dev.hcapp.io/meter/v2/ai/completions` | Revenium API endpoint |
| `REVENIUM_ORG_ID` | No | `ark_poc` | Organization identifier |
| `REVENIUM_PRODUCT_ID` | No | - | Product identifier (optional) |
| `OTEL_TRACE_FILE` | No | `/var/log/otel/ark-traces.jsonl` | Path to OTEL trace file |
| `CHECKPOINT_FILE` | No | `/var/lib/bridge/checkpoint.json` | Path to checkpoint state file |
| `POLL_INTERVAL_SECONDS` | No | `0.5` | Polling interval for file changes |
| `MAX_DEDUPE_KEYS` | No | `10000` | Maximum deduplication keys to keep in memory |

### Helm Chart Values

Key configuration options in `values.yaml`:

```yaml
# Collector configuration
collector:
  image: otel/opentelemetry-collector:latest
  otlpHttpPort: 4318
  filePath: /var/log/otel/ark-traces.jsonl

# Bridge configuration
bridge:
  image: revenium/ark-otel-bridge:local
  pollIntervalSeconds: "0.5"

# Revenium API settings
revenium:
  apiUrl: "https://api.dev.hcapp.io/meter/v2/ai/completions"
  orgId: "your-org-id"
  apiKey: "your-api-key"
```

## Architecture

### Sidecar Pattern

The Helm deployment creates a pod with two containers sharing volumes:

```
┌─────────────────────────────────────────────────────────┐
│ Pod: ark-revenium-bridge                                │
│                                                           │
│  ┌──────────────────────┐      ┌────────────────────┐  │
│  │ OTEL Collector       │      │ Revenium Bridge    │  │
│  │                      │      │                    │  │
│  │ - Receives OTLP/HTTP │      │ - Tail-reads file  │  │
│  │ - Batches traces     │      │ - Extracts LLM     │  │
│  │ - Exports to file    │      │ - Posts to API     │  │
│  └──────────┬───────────┘      └────────┬───────────┘  │
│             │                            │              │
│             └──────┬─────────────────────┘              │
│                    │ Shared Volume                      │
│              /var/log/otel/                             │
│              ark-traces.jsonl                           │
└─────────────────────────────────────────────────────────┘
```

### Bridge Processing Flow

1. **Polling Loop**: Monitors trace file for new data
2. **JSONL Parsing**: Reads one OTLP trace per line, once the line is finished
3. **Span Extraction**: Extracts spans from nested `resourceSpans → scopeSpans → spans` structure
4. **Filtering**: Processes only LLM spans (`openinference.span.kind == "LLM"`)
5. **Deduplication**: Tracks `trace_id:span_id` to avoid duplicates
6. **Transformation**: Maps OTLP attributes to Revenium's API schema
7. **API Post**: Sends metering data to Revenium
8. **Retry**: Sends a record again when a send fails
9. **Checkpointing**: Saves file offset and dedupe keys atomically after each record

### When a Send Fails

The bridge sends the record again with the same transaction ID, so its usage is counted once. Later records wait until it is accepted or given up on.

| What happened | Tries |
|---------------|-------|
| Revenium refused or redirected the record, or its answer makes no sense | 3 |
| The service, key or address is at fault, or no answer came back | 60, about an hour |
| Revenium cannot be reached, or no key is set | No limit |

The Helm chart's default key, `REPLACE_ME`, counts as a wrong key, not as no key. Until `revenium.apiKey` is set to a real key, records are given up on after their tries.

A success status means the record was accepted, even if the rest of the answer is damaged. The bridge does not follow redirects, so set `REVENIUM_API_URL` to the address that accepts records.

Pauses between tries grow to one minute, except in the first case, where the record is tried again after one poll interval. When the tries are used up, the bridge logs that the record's usage is not recorded and continues with the next one.

Records that are still waiting are kept only in the trace file. Replacing the pod removes that file, and those records are lost. A collector restart does not empty the file, only a replaced pod does, and a collector killed within about a second of a large write can lose that batch and the next one.

### Crash Resilience

- **Checkpointing**: File offset and processed span IDs persisted to disk
- **Atomic Writes**: Checkpoint written to temp file, then renamed
- **Graceful Shutdown**: SIGINT/SIGTERM triggers checkpoint save before exit
- **File Rotation**: Automatically detects and handles log rotation

## Data Mapping

### OTLP to Revenium Field Mapping

| OTLP Attribute | Revenium Field | Notes |
|----------------|----------------|-------|
| `gen_ai.usage.input_tokens` | `inputTokenCount` | Falls back to `tokens.prompt` |
| `gen_ai.usage.output_tokens` | `outputTokenCount` | Falls back to `tokens.completion` |
| `gen_ai.usage.total_tokens` | `totalTokenCount` | Falls back to `tokens.total` |
| `llm.model.name` | `model` | Model identifier |
| `llm.model.type` | `provider` | Provider name (e.g., "OpenAI") |
| `agent.name` | `agent` | Agent identifier from AGENT spans |
| `tool.name` | `taskType`, `operationSubtype` | Tool/function name |
| `url.full` | - | Used to infer operation type |
| Status code 2 | `stopReason: "ERROR"` | OTLP error status |
| Status code 0, 1 | `stopReason: "END"` | Success or unset |

### Cache Tokens

As of December 28, 2026 (Ark v0.2.1), cache tokens are not counted correctly for model calls made by Ark's built-in completions engine, which runs agents that have no `executionEngine` set. Ark does not include cache read or cache write counts in the traces it sends for those calls.

The bridge does not read cache counts from traces, so it records both as zero for every call it sends, even when a trace contains them. For the built-in engine's calls, any cached tokens included in the input count are priced as ordinary input. The cost shown in Revenium can be too high for calls that read from the cache and too low for calls that write to it.

This note does not mean that usage from Ark's separate executor add-ons is counted correctly.

### Operation Type Detection

- **CHAT**: Default for LLM spans, `/chat/completions` endpoints
- **EMBED**: URLs containing `/embeddings`
- Other types are inferred from URL patterns or span names

## Building and Deploying

### Build Docker Image

```bash
# Build locally
docker build -t revenium/ark-otel-bridge:local .

# Build and tag for registry
docker build -t your-registry/ark-otel-bridge:v1.0.0 .
docker push your-registry/ark-otel-bridge:v1.0.0
```

### Update Helm Chart

```bash
# Update values
helm upgrade ark-revenium-bridge ./ark-revenium-bridge \
  --set bridge.image=your-registry/ark-otel-bridge:v1.0.0 \
  --set revenium.apiKey="$REVENIUM_API_KEY"

# View generated manifests
helm template ark-revenium-bridge ./ark-revenium-bridge
```

## Monitoring and Debugging

### Check Bridge Logs

```bash
# Follow bridge logs
kubectl logs -n observability -l app.kubernetes.io/name=ark-revenium-bridge \
  -c revenium-bridge -f

# Check OTEL collector logs
kubectl logs -n observability -l app.kubernetes.io/name=ark-revenium-bridge \
  -c otel-collector -f
```

### Verify Checkpoint State

```bash
# Exec into bridge container
kubectl exec -n observability -it <pod-name> -c revenium-bridge -- sh

# Check checkpoint file
cat /var/lib/bridge/checkpoint.json
```

### Test OTEL Collector Endpoint

```bash
# Port-forward to collector
kubectl port-forward -n observability svc/ark-revenium-bridge-otel 4318:4318

# Send test trace (requires valid OTLP payload)
curl -X POST http://localhost:4318/v1/traces \
  -H "Content-Type: application/json" \
  -d @test-trace.json
```

## Development

### Running Tests Locally

`python -m unittest` runs the tests. The chart tests need Helm and are skipped without it.

Create a test trace file:

```bash
# Generate sample OTLP trace
cat > /tmp/test-traces.jsonl << 'EOF'
{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"abc123","spanId":"span1","name":"test","startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"1700000001000000000","attributes":[{"key":"openinference.span.kind","value":{"stringValue":"LLM"}},{"key":"gen_ai.usage.input_tokens","value":{"intValue":"100"}},{"key":"gen_ai.usage.output_tokens","value":{"intValue":"50"}},{"key":"llm.model.name","value":{"stringValue":"gpt-4"}}],"status":{"code":1}}]}]}]}
EOF

# Run bridge
export OTEL_TRACE_FILE=/tmp/test-traces.jsonl
export CHECKPOINT_FILE=/tmp/checkpoint.json
export REVENIUM_METERING_API_KEY=test-key
python ark-revenium-bridge/bridge.py
```

### Code Structure

```
bridge.py
├── Configuration (lines 9-21)
├── Signal handling (lines 25-31)
├── Checkpointing (lines 36-50)
├── OTLP parsing (lines 54-111)
├── Revenium mapping (lines 115-178)
├── API client (lines 180-199)
└── Main polling loop (lines 203-281)
```

## Troubleshooting

### Bridge Not Sending Data

1. Check if trace file exists and has data:
   ```bash
   kubectl exec -n observability <pod> -c revenium-bridge -- ls -lh /var/log/otel/
   kubectl exec -n observability <pod> -c revenium-bridge -- head /var/log/otel/ark-traces.jsonl
   ```

2. Verify API credentials:
   ```bash
   kubectl get secret -n observability ark-revenium-bridge-revenium -o yaml
   ```

3. Check for errors in logs:
   ```bash
   kubectl logs -n observability <pod> -c revenium-bridge | grep ERROR
   ```

4. Check for usage that is waiting or was not recorded:
   ```bash
   kubectl logs -n observability <pod> -c revenium-bridge | grep -iE "not being recorded|not recorded"
   ```
   - `Usage is not being recorded`: a record was not accepted and will be sent again. The lines before it give the reason.
   - `REVENIUM_METERING_API_KEY is not set`: no key is set, so nothing is sent.
   - `Giving up on span`: the record's tries are used up. Its usage is not recorded.
   - `Skipping a line that cannot be read` or `Skipping span`: the trace data could not be turned into a usage record.

### Duplicate Metering Events

- Check checkpoint file is being written correctly
- Verify `MAX_DEDUPE_KEYS` is sufficient for your trace volume
- Confirm file rotation isn't clearing checkpoint inappropriately

### Missing Token Counts

- Verify your application is sending OTLP traces with `gen_ai.*` attributes
- Check the span kind is set to `LLM` via `openinference.span.kind`
- Review collector logs to ensure traces are being received

## License

[Your License Here]

## Contributing

[Your Contributing Guidelines Here]

## Support

For issues and questions:
- GitHub Issues: [Repository URL]
- Documentation: See [CLAUDE.md](./CLAUDE.md) for development guidance
