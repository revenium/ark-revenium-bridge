# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is an OpenTelemetry to Revenium bridge that extracts AI/LLM telemetry data from ARK's OpenTelemetry collector and forwards it to Revenium's metering API for usage tracking and billing.

The bridge reads OpenTelemetry span data (either from file exports or kubectl logs) containing LLM interaction metrics (tokens, model info, timing) and transforms them into Revenium completion payloads.

## Architecture

Two implementation approaches exist:

1. **bridge.py** - File-based approach that reads JSON span exports from the OTel collector pod
2. **ark_otel_to_revenium_poc.py** - Log-based approach that parses debug exporter output from kubectl logs

Both implementations:
- Extract span data from OpenTelemetry (trace IDs, timestamps, attributes)
- Identify "query" or "CHAIN" spans as metering units
- Parse LLM-specific attributes (token counts, model names, providers)
- Transform to Revenium API payload format
- POST to Revenium metering endpoint

### Key Data Flow

```
OTel Collector → Span Export (JSON or Debug Logs) → Bridge Parser → Revenium API
```

The bridge identifies spans with:
- Names starting with "query." OR
- Attribute `openinference.span.kind` = "CHAIN" or "LLM"

## Environment Setup

Required environment variables:
- `REVENIUM_METERING_API_KEY` - API key for Revenium (required)
- `REVENIUM_ORG_ID` - Organization ID (defaults: "demo-org" or "ark_poc")
- `REVENIUM_PRODUCT_ID` - Product ID (optional)

Daemon mode configuration (ark_otel_to_revenium_poc.py only):
- `DAEMON_MODE` - Run continuously (default: "true")
- `POLL_INTERVAL_SECONDS` - Seconds between polls (default: 30)
- `LOG_WINDOW` - How far back to look for logs (default: "1m")

Set up Python environment:
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install requests
```

## Running the Bridge

### File-based (bridge.py):
```bash
python bridge.py
```
Reads from `/var/log/ark-traces.json` inside the otel-collector pod in the observability namespace. Runs once and exits.

### Log-based (ark_otel_to_revenium_poc.py):

**Daemon mode (default)** - continuously polls for new traces:
```bash
python ark_otel_to_revenium_poc.py
```

**One-shot mode** - runs once and exits:
```bash
DAEMON_MODE=false python ark_otel_to_revenium_poc.py
```

**Custom configuration**:
```bash
DAEMON_MODE=true \
POLL_INTERVAL_SECONDS=60 \
LOG_WINDOW=2m \
python ark_otel_to_revenium_poc.py
```

The daemon mode automatically:
- Tracks processed spans to avoid duplicates
- Handles graceful shutdown on SIGINT/SIGTERM (Ctrl+C)
- Continues running on transient errors
- Limits memory usage by capping the duplicate tracking cache

Both require kubectl access to the observability namespace.

### Running as a System Service

To run as a systemd service, create `/etc/systemd/system/otel-revenium-bridge.service`:

```ini
[Unit]
Description=OTEL to Revenium Bridge
After=network.target

[Service]
Type=simple
User=<your-user>
WorkingDirectory=/path/to/otel-revenium-bridge
Environment="REVENIUM_METERING_API_KEY=<your-key>"
Environment="REVENIUM_ORG_ID=ark_poc"
Environment="DAEMON_MODE=true"
Environment="POLL_INTERVAL_SECONDS=30"
Environment="LOG_WINDOW=1m"
ExecStart=/path/to/.venv/bin/python ark_otel_to_revenium_poc.py
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Then enable and start:
```bash
sudo systemctl daemon-reload
sudo systemctl enable otel-revenium-bridge
sudo systemctl start otel-revenium-bridge
sudo systemctl status otel-revenium-bridge
```

## Key Implementation Details

### Span Attribute Mapping

The bridge looks for these OpenTelemetry attributes and maps them to Revenium fields:

- Token counts: `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`, `gen_ai.usage.total_tokens`
  - Fallbacks: `tokens.prompt`, `tokens.completion`, `tokens.total`
- Model: `llm.model.name`
- Provider: `llm.model.type` or `type` (defaults to "OpenAI")
- Agent: `agent.name`
- Transaction ID: `session.id` or `query.name` (generates UUID if missing)

### Revenium Payload Structure

The payload sent to `https://api.revenium.io/meter/v2/ai/completions` includes:
- Token counts (input, output, total, reasoning, cache)
- Model and provider information
- Timing data (requestTime, responseTime, requestDuration, timeToFirstToken)
- Organization and product IDs
- Operation metadata (costType: "AI", operationType: "CHAT", taskType: "chat")

Null values are stripped before sending.

### Kubernetes Dependencies

Both scripts use kubectl to access the OTel collector in the observability namespace:
- Pod selection: `-l app=otel-collector`
- Deployment: `deployment/otel-collector`
- Namespace: `observability`

## API Endpoints

- Production: `https://api.revenium.io/meter/v2/ai/completions`
- QA: `https://api.qa.revenium.ai/meter/v2/ai/completions`

The QA endpoint is used in ark_otel_to_revenium_poc.py.