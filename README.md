# Logarys Ingestor

`POST /ingest/:source` selects a pipeline by its configured source, checks its producer credential, normalizes and redacts events, and publishes them to NATS JetStream. A successful response confirms broker acknowledgement. Storage Manager writes to MongoDB asynchronously.

## Try a local pipeline

Use Node.js 24, npm, Bash, OpenSSL, jq and curl with an isolated JetStream server on loopback. Run the following in a fresh checkout. The example creates a private configuration directory and starts the service in the background.

```bash
npm ci
npm run build
umask 077
demo=$(mktemp -d)
export CONF_FILE="$demo/pipelines.json" CONF_PIPELINES_DIR="$demo/pipelines.d"
mkdir "$CONF_PIPELINES_DIR"
printf '{"defaults":{}}\n' > "$CONF_FILE"
export APP_HOST=127.0.0.1 APP_PORT=3000 NATS_URL=nats://127.0.0.1:4222
export INGESTOR_API_TOKEN=$(openssl rand -hex 32)
producer_token=$(openssl rand -hex 32)
printf '%s' "$producer_token" | jq -Rs '{
  id: "orders", source: "orders-api", enabled: true,
  parser: {type: "json"},
  publish: {subject: "logs.orders.normalized"},
  security: {mode: "header", token: .}
}' > "$CONF_PIPELINES_DIR/orders.json"
node dist/main.js &
ingestor_pid=$!
```

Wait for readiness, then send a single JSON record in the `raw` string. Keep the same shell open.

```bash
base=http://127.0.0.1:3000
curl -fsS --retry 10 --retry-connrefused --retry-delay 1 "$base/health/ready"
event_key=$(openssl rand -hex 16)
curl -fsS "$base/ingest/orders-api" \
  -H @<(printf 'x-token: %s\n' "$producer_token") \
  -H "Idempotency-Key: $event_key" \
  -H 'Content-Type: application/json' \
  -d '{"raw":"{\"level\":\"error\",\"message\":\"Checkout timeout\"}"}' |
  jq '{accepted, eventId, pipelineId, level: .normalizedLog.level}'
```

Expect `accepted: true`, a stable `eventId`, pipeline `orders` and level `ERROR`. Stop the demo with `kill "$ingestor_pid"`. Remove the private demo directory and its credentials after testing.

## Event identity and retries

- Generate one opaque `Idempotency-Key` per event or batch. Alternatively send `eventId` in the outer JSON. Use 1–200 printable ASCII characters without spaces. If both are supplied, they must match. Identity is scoped to the pipeline. Without a key, a single JSON record may use an embedded `eventId`, otherwise each submission receives a fresh identity.
- Parsers include `raw`, `json`, `regex` and `loki`. A Loki JSON push uses `streams` instead of `raw`. A keyed batch uses row positions. Unkeyed batches derive IDs from sanitized row content and occurrence. All rows are validated before publication. Split batches exceeding 1,000 rows or 1 MiB of expanded stream labels.
- On a timeout or HTTP 503, retry the **unchanged request** with the same key and row order. A publication failure can return `confirmedCount`, `confirmedEventIds`, `unconfirmedEventId` and `remaining`. A timed-out row may have reached JetStream.
- `Nats-Msg-Id` combines event identity and a fingerprint of sanitized content. Storage Manager checks replays against stored data. Reusing the same key for different content risks quarantine. Keep retries within the retention window.

## Configuration and security

Set `security.mode` on each pipeline. Prefer `header` with a separate nonblank `security.token` per producer. Query tokens can leak into logs. Explicit `none` is for isolated tests. A missing or invalid producer token returns 403. An unknown or disabled source returns 409.

The Ingestor removes `context.raw` and recognized sensitive fields before publishing or returning normalized events. It masks common credentials and email addresses. Remove secrets at the producer too. Use `LOG_STRICT_SOURCES` for a comma-separated list of configured sources requiring restricted metadata. Set a separate `LOG_EMAIL_HMAC_KEY` of at least 32 characters on all replicas only if stable email pseudonyms are needed.

| Setting | Operational guidance |
|---|---|
| `LOGARYS_TLS_CERT_FILE`, `LOGARYS_TLS_KEY_FILE` | Supply both files for native HTTPS. Mount keys read-only. Expose only required ingestion routes. |
| `NATS_URL`, `NATS_USER`, `NATS_PASSWORD`, `NATS_TLS_CA_FILE` | Require authenticated TLS in production. Set both credentials and restrict broker permissions. Align `NATS_STREAM` and `NATS_SUBJECTS` with Storage Manager, default `LOGS` and `logs.>`. |
| `INGESTOR_API_TOKEN` | Management bearer token for `/pipelines`, `/pipelines/config`, `/pipelines/:id`, enable, disable and `POST /pipelines/reload`. Keep private. Responses may contain credentials. |
| `STORAGE_MANAGER_URL`, `STORAGE_MANAGER_API_TOKEN` | Configure an HTTPS base URL and Storage Manager's `API_TOKEN`. Set `NODE_EXTRA_CA_CERTS` for private trust. Without remote configuration, the service uses local files. |
| `CONF_FILE`, `CONF_PIPELINES_DIR` | The image uses `/conf/pipelines.json` and `/conf/pipelines.d`. Give each replica its own private, writable directories for UID 1000. |

A remote list is authoritative even when empty. Use `PIPELINE_IMPORT_LOCAL_ON_EMPTY=true` only once to seed a fresh deployment from reviewed files. An existing synchronized mirror is ineligible. Replicas poll every `PIPELINE_CONFIG_REFRESH_MS` (default 30,000). Keep it positive and below `PIPELINE_CONFIG_MAX_AGE_MS` (default 120,000). Manual reload affects one replica.

`GET /health/live` checks liveness. `GET /health/ready` requires JetStream and fresh configuration. Stale configuration blocks ingestion with 503. Keep both probes internal.

## Tests

Run `npm test` in an isolated checkout with Docker Compose and a compatible sibling `../logarys-storage-manager`. The suite uses real test services, publishes development ports and removes its Compose volumes. Keep it separate from production data.
