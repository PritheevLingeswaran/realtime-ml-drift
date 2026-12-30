# Security

## What is in place

| Risk | Protection |
| --- | --- |
| Unknown callers | `x-api-key` must match `RTML_API_KEY` on every endpoint except health and `/metrics`. Admin actions need the separate `RTML_ADMIN_API_KEY`. |
| Forgotten setup | With `app.env: prod` the service refuses to start with missing, short, equal or default keys, or with synthetic traffic. |
| Huge requests | Bodies are counted as they arrive, so chunked requests are limited too (`api.max_request_bytes`). |
| Floods | Limit per client address (`api.max_requests_per_minute_per_ip`). |
| Bad values | Infinite, oversized or far-future values are rejected before they can damage window state. |
| Memory growth | Caps on entities, events per entity, remembered ids and remembered clients. |
| Other websites | Cross-origin requests are off unless `api.cors_allowed_origins` lists the origin. |
| Vulnerable packages | Versions and hashes are pinned in `requirements.lock`, and CI runs `pip-audit` on it. |
| Snapshot tampering | Snapshots are plain JSON. No pickle is loaded, so a changed file cannot run code. |
| Container escape | No root, no capabilities, read-only file system. |

## What you still have to provide

- TLS, through a reverse proxy.
- The rate limit sees the address of the proxy, not of the caller. Limit callers at the proxy.
- Network rules for `/metrics`, Prometheus and Grafana.
- Disk encryption. Snapshots and `alerts.jsonl` contain entity ids, amounts and merchants.
- A secret manager and key rotation. Changing a key needs a restart.
- One shared key per role gives no per-user permissions. `x-admin-actor` is written to the audit log
  but is not verified.
- The dashboard loads fonts and Chart.js from public CDNs.

## Not logged

Full events are not logged. Validation errors do not repeat the input.
