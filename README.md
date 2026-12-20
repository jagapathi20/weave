# Weave

A real-time collaborative text-editing backend written in Go. Several people edit the same document at once, from different browsers and different server instances, and everyone converges to the same text without a central lock or a "last write wins" arbiter.

**Live deployment:** https://weave-2.onrender.com (Render + Neon Postgres + Upstash Redis + Cloudflare R2). The free tier sleeps when idle, so the first request can take about a minute.

## What it does

- **Conflict-free editing.** A run-length RGA text CRDT: concurrent inserts and deletes from any number of users merge deterministically, in any arrival order.
- **Real-time sync over WebSockets.** One goroutine owns each open document (single writer, no locks on the hot path); slow clients are dropped instead of stalling the document.
- **Horizontal scaling.** Several server instances share documents through a Redis pub/sub bus. Each document has exactly one owning instance (a Redis lease); a client that lands on the wrong instance is redirected to the right one.
- **Durable documents.** Snapshots go to object storage (Cloudflare R2) with a Redis cache; a crash loses at most one flush interval. Idle documents are saved and evicted from memory.
- **Accounts and security.** argon2id password hashing, short-lived JWT access tokens with key rotation, rotating refresh tokens with theft (reuse) detection, single-use WebSocket tickets so no token appears in a URL, login rate limiting, CORS allowlist.
- **Per-document authorization.** Owner / read / write collaborators plus link sharing (`none | read | write`). Revoking access closes the person's open WebSocket on every instance within moments.
- **Load-balancer ready.** Three HAProxy configurations (recommended: route by document with consistent hashing) and `cmd/lbcheck`, a tool that checks a balancer routes redirected clients correctly. `/healthz` with graceful drain on SIGTERM.
- **Observability.** Prometheus metrics with bounded label cardinality: hub queue depth and wait (measured from the sender's side, since the hub's channels are unbuffered), processing time, dropped clients, replication errors, flushes, connection outcomes, forced closes and auth events. Structured `log/slog` logs (text or JSON) tagged with instance, document and client, with failure lines rate-limited per cause. A per-message trace id follows an edit through the hub and across instances, and is quoted in error replies. *(Planned: alert rules.)*

## Architecture in one picture

```
 browser ──HTTPS──▶ load balancer ──▶ instance A ──┐
 browser ──WSS────▶ (hash by doc)  ──▶ instance B ──┼── Redis: pub/sub bus, ownership leases,
                                                    │          WebSocket tickets, rate limits
                                                    ├── Postgres: users, documents, sharing, refresh tokens
                                                    └── R2: document snapshots
```

Details, trade-offs and failure modes: [System_Design.md](System_Design.md).

## Repository layout

| Path | Purpose |
|---|---|
| `crdt/` | The text CRDT (runs, tombstone bitmaps, snapshots, frozen views) |
| `ws/` | Hubs, client pumps, WebSocket protocol, auth/authorization hooks, replication, instrumentation |
| `auth/` | Passwords, JWT, refresh rotation, tickets, rate limiting, `/auth/*` HTTP API |
| `perms/` | Permission-change events over Redis, delivered to open connections |
| `docs/` | `/docs` HTTP API: create, list, share, collaborators, delete |
| `meta/` | Postgres access and embedded migrations |
| `ownership/` | Document leases (memory and Redis) |
| `bus/` | Cross-instance pub/sub (memory and Redis) |
| `store/` | Snapshot storage: R2, Redis cache, codec |
| `cmd/lbcheck/` | Tool that checks a load balancer routes redirected clients correctly |
| `obs/` | Prometheus metrics and the `/metrics` handler |
| `deploy/` | HAProxy configs |

## HTTP and WebSocket surface

| Endpoint | Purpose |
|---|---|
| `POST /auth/register`, `/auth/login`, `/auth/guest`, `/auth/refresh`, `/auth/logout` | Accounts and sessions |
| `POST /auth/ws-ticket` | Exchange an access token for a single-use WebSocket ticket |
| `GET /auth/me` | Who am I |
| `POST /docs`, `GET /docs` | Create (server-generated id) and list documents |
| `GET/PATCH/DELETE /docs/{id}` | Inspect, change title/link sharing, delete |
| `PUT /docs/{id}/collaborators`, `DELETE /docs/{id}/collaborators/{user}` | Share and unshare |
| `GET /ws?doc={id}&ticket={ticket}` | The editing WebSocket |
| `GET /healthz` | Load-balancer health (503 while draining) |
| `GET /metrics` | Prometheus metrics (only if `METRICS_TOKEN` is set; bearer token required) |

WebSocket messages: `insert`, `delete`, `reauth` (client to server); `sync`, `insert_ack`, `delete_ack`, `access`, `reauth_ok`, `redirect`, `error` (server to client; an error caused by a client message carries that message's `trace` id, which appears in the server's log lines for it). Server-initiated close codes: `1001` reconnect (instance stopping or document moved; reconnect after a short random delay), `4307` redirect to the owning instance, `4401` token expired, `4403` identity mismatch, `4404` access revoked or document deleted.

## Running it

Requires Go. Redis and Postgres are needed for multi-instance operation and accounts; R2 is optional (without it documents live only in memory and are lost on restart).

```bash
# Full setup: accounts + cross-instance sync
export DATABASE_URL=postgres://user:pass@localhost:5432/weave
export REDIS_URL=redis://localhost:6379
export JWT_SECRET=$(openssl rand -hex 32)   # setting this turns authentication ON (needs DATABASE_URL)
export PORT=8080
go run .
```

Without `JWT_SECRET` the server runs **open**: anyone can open any document. That is for local development only; the server logs a warning.

Optional configuration:

| Variable | Meaning |
|---|---|
| `R2_ENDPOINT`, `R2_BUCKET`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` | Snapshot storage |
| `INSTANCE_ID`, `PUBLIC_URL` | Identity of this instance and the URL clients should use (needed for redirects behind a balancer) |
| `OWNERSHIP=off`, `PUBSUB=off` | Disable leases / cross-instance replication (single-instance development) |
| `ALLOW_GUEST=on` | Enable `/auth/guest` for no-signup demos |
| `CORS_ORIGINS` | Exact allowed browser origins |
| `JWT_SECRET_PREVIOUS` | Previous signing key, for rotation |
| `ACCESS_TTL`, `REFRESH_TTL`, `GUEST_TTL` | Token lifetimes |
| `TRUST_PROXY_HOPS` | How many proxies to trust for client IP (rate limiting) |
| `FLUSH_INTERVAL`, `IDLE_TIMEOUT`, `OWNER_TTL`, `OWNER_RENEW` | Persistence and lease timing |
| `SHUTDOWN_DRAIN` | How long `/healthz` reports 503 before shutdown (default 5s, `0` to skip) |
| `METRICS_TOKEN` | Serve `/metrics` on the public port, requiring `Authorization: Bearer <token>` |
| `METRICS_ADDR` | Serve `/metrics` without a token on a separate, private listener (e.g. `127.0.0.1:9090`) |
| `LOG_FORMAT` (`text`/`json`), `LOG_LEVEL` (`debug`/`info`/`warn`/`error`) | Logging; `debug` logs every applied op with its trace id |

## Deploying (Render)

`Dockerfile` builds a static binary into a distroless image; `render.yaml` records the Render configuration. Three settings are specific to Render:

- **`TRUST_PROXY_HOPS=1`.** Render's router adds one `X-Forwarded-For` hop. Left at 0, every visitor appears to come from the router's address and all of them share one login rate limit.
- **`OWNERSHIP=off`.** Ownership redirects a client to the instance that owns its document, which needs a balancer that can route to a named instance (see `deploy/haproxy/`, tested with `cmd/lbcheck`). Render gives every instance the same URL, so during a deploy, when the old and new instances overlap for about 60 seconds, a redirect would point back at the router. With ownership off, both instances serve and stay in sync through Redis pub/sub, which is the mode the replication layer was built for first.
- **`SHUTDOWN_DRAIN=0`.** Render moves traffic to the new instance before sending SIGTERM, so there is nothing to drain; the flush that follows must finish within Render's shutdown delay (30 seconds by default).

Use a database, bucket and Redis of Weave's own: the schema and the snapshot format are not compatible with earlier prototypes.

## Tests

```bash
go vet ./...
go test ./...                    # needs REDIS_TEST_URL and PG_TEST_URL for the integration tests
go test -race ./...
```

The suite includes randomized and differential CRDT tests against a simple reference implementation, real Redis and Postgres integration tests, and multi-instance replication tests. 

## Design notes and honest limits

- Redis pub/sub is at-most-once. A lost message can make instances diverge; this is logged but not automatically repaired.
- The CRDT keeps tombstones forever (no garbage collection), so a heavily edited document only grows.

See [System_Design.md](System_Design.md) for the full list.