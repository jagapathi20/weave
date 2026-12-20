# Weave: System Design

This document describes the system as it stands after Phase 4 (persistence, multi-instance, authentication, authorization, load balancing, observability). The reasoning notes from the first two phases, written as the design was discovered, are kept verbatim in the [appendix](#appendix-early-design-notes-phases-1-2). The per-stage documents (`STAGE-xx-*.md`) hold the measurements and every deviation from the original plan.

## 1. Goals and non-goals

**Goals.** Many users edit one document concurrently with convergence guaranteed; edits appear in other browsers in real time; the service scales past one process; documents survive restarts; access is controlled per document and can be revoked live; the system can be operated and debugged by someone who did not write it.

**Non-goals (deliberately out of scope).** Rich text, cursors/presence, offline editing with long-lived divergent replicas, end-to-end encryption, multi-region deployment.

## 2. Components

```
                      ┌─────────────────────────── instance A ───────────────────────────┐
 browser ─┐           │ HTTP: /auth /docs /healthz /metrics                              │
          ├─ LB ─────▶│ WS:   /ws  ─▶ Client(readPump, writePump) ─▶ Hub (1 per doc)    │
 browser ─┘  (hash    │                                  │   owns *crdt.Document         │
              by doc) │                                  ▼                               │
                      │          bus.Bus ◀── Redis pub/sub ──▶ other instances          │
                      └──────────────┬──────────────┬──────────────┬─────────────────────┘
                                     │              │              │
                                  Redis          Postgres          R2
                          (bus, leases, tickets,  (users, docs,   (document
                           rate limits, perms)    sharing, tokens) snapshots)
```

| Package | Responsibility |
|---|---|
| `crdt` | The data structure. No I/O, no goroutines. |
| `ws` | Hub (one goroutine per document), client pumps, protocol, replication, flush/idle/eviction, authorization enforcement, instrumentation |
| `bus` | Publish/subscribe interface with memory and Redis implementations |
| `ownership` | One lease per document across instances |
| `store` | Snapshot storage (R2, Redis cache, codec) |
| `meta` | Postgres: users, documents, collaborators, refresh tokens; embedded migrations |
| `auth` | Passwords, JWT, refresh rotation, tickets, rate limits, HTTP API |
| `perms` | Permission-change events and the in-process router that delivers them |
| `docs` | Document management HTTP API |
| `obs` | Trace ids and metrics |

Rule of thumb that shaped the layout: packages that decide things (`crdt`, `meta`, `auth`) do not know about WebSockets, and `ws` asks them questions through small interfaces, which is why `ws` is testable with fakes.

## 3. The CRDT

An RGA (Replicated Growable Array) over characters. Every character has a unique id `(site, counter)` and records the id of the character it was inserted after. Integration of a remote insert uses a total order on ids to place it among concurrent siblings, so every replica reaches the same sequence regardless of arrival order. Deletes mark a tombstone rather than removing the element, because a concurrent insert may still name the deleted character as its anchor.

Representation: consecutive characters from one site are stored as a **run** (a string plus a base id), with deletions as a per-run **bitmap**. Typing a word is one run, not one element per letter. A mid-run insert splits the run. Lookup of an id is a binary search over a site's runs. `Freeze()` produces a consistent read-only view in O(runs) so a snapshot can be encoded off the hub goroutine.

The simple per-character implementation is kept in the tests as an **oracle**: randomized differential tests apply the same operations to both and require identical output.

Assumption: an op is applied only after the op it depends on (causal delivery). The hub gives this per instance (section 4); the cross-instance case is section 6.

## 4. Concurrency model: the hub

One goroutine per open document (the **hub**) exclusively owns its `*crdt.Document` and its client set. Nothing else touches them, so there is no mutex on the hot path, and the order in which the hub applies ops is by construction the order in which it broadcasts them (the property a lock cannot give, see appendix).

Per connection, two goroutines: a **readPump** that parses frames and sends requests to the hub, and a **writePump** that drains a bounded outbound channel to the socket. The hub never writes to a socket. It does a non-blocking send into each client's channel; if that channel is full the client is **dropped** (closed, to reconnect and re-sync) instead of stalling everyone.

Other hub-side design points:

- **Joining.** A new client's snapshot is encoded from a frozen view off the hub goroutine, so a large document does not pause editing. Ops that arrive meanwhile are buffered per joiner and delivered after the snapshot, preserving order.
- **Registry** (`HubManager`) is the one place a mutex is used: it is a shared lookup table with no natural owner. Concurrent first requests for one document share a single creation, so two hubs can never exist for one document.
- **Flush and eviction.** A hub with unsaved edits writes a snapshot every flush interval; a hub with no clients for the idle timeout saves, releases its lease and exits.
- **Backpressure on the way in** is natural: senders block on the hub's unbuffered channel, which is also what the queue-depth metric counts.

## 5. Persistence

Document **content** (a large blob overwritten constantly) lives in R2 behind a Redis cache. Document **metadata** (owner, title, sharing, timestamps) lives in Postgres, which is good at small relational rows and bad at rewriting big blobs. The snapshot format is run-length encoded (v2) and still reads v1. A crash can lose at most the edits since the last flush; that interval is the durability knob.

## 6. Multiple instances

- **Replication.** Each hub publishes its applied ops to a per-document channel on the bus and applies those it receives from other instances (without re-publishing, which would loop). Publishing is queued off the hub goroutine so Redis latency cannot stall editing.
- **Ownership.** A Redis lease ensures one instance is the document's owner (the one that flushes it). A client that reaches a non-owner is told, with close code `4307` and a `weave_instance` cookie, where to go. Leases are renewed and a lost lease stops the hub rather than risking two writers to storage. If the registry cannot be reached the server **fails closed** (refuses) rather than risk two owners.
- **Delivery guarantee: at-most-once.** Redis pub/sub can drop a message. A dropped op can leave another instance missing a dependency (counted as `weave_ops_total{source="remote",result="rejected"}`) and the instances diverge until the document is reloaded. This is the largest known correctness gap. It is **counted, logged (rate-limited) and alertable** (that counter, plus `weave_replication_errors_total` on the publishing side) but not repaired. The repair would be a per-document resync (re-fetch the owner's snapshot) triggered by that signal.

## 7. Authentication

- **Passwords:** argon2id, memory 19 MiB, 2 passes, concurrency bounded by a semaphore so a burst of logins cannot exhaust memory.
- **Access tokens:** short-lived HS256 JWTs; the algorithm is pinned (no `alg` confusion); `kid` plus `JWT_SECRET_PREVIOUS` allow key rotation without logging everyone out.
- **Refresh tokens:** opaque random strings stored only as SHA-256 hashes, grouped in a *family*. Each use rotates the token. Presenting an already-rotated token after a 5 s grace window (which covers a client that lost the response) is treated as theft and revokes the family. Inside the grace window the caller gets `409 refresh_race` instead.
- **WebSockets:** browsers cannot set headers on a WebSocket, and a token in the URL ends up in logs. So the client first calls `POST /auth/ws-ticket` and connects with a **single-use, short-lived ticket** (atomic Redis `GETDEL`), never the token itself.
- **Long-lived sockets:** the server enforces token expiry on open connections; the client sends `reauth` with a fresh token, otherwise the server closes with `4401`. A token for a different user closes with `4403`.
- **Abuse limits:** login attempts are limited on three keys (email+IP, IP, email). If Redis is down the limiter fails open (availability over lockout) and says so in the logs. `TRUST_PROXY_HOPS` controls which forwarded address counts as the client.
- **Guests:** optional (`ALLOW_GUEST=on`); throwaway accounts that can join documents but cannot create them.

## 8. Authorization

One question is asked everywhere: `meta.Store.AccessFor(user, doc)` returns the best of *owner*, *collaborator level* and the document's *link_access* (`none|read|write`) in a single query. Both the HTTP API and the WebSocket layer use it, so the two cannot disagree.

- A document the caller cannot read answers **404**, not 403, so ids cannot be probed; 403 only when the caller has some access but not enough.
- Read-only members' edits are rejected by the server (a modified client cannot write).
- **Live revocation.** Changes publish a permission event on Redis. Each instance has one `PSUBSCRIBE perms:*` and an in-process router to the affected connections, which re-check and close with `4404` if access is gone. Events are **triggers, not verdicts**: the connection always re-asks the database. Subscription happens *before* the first read (watch-before-read) so a change between "check" and "subscribe" cannot be missed, and a resync event follows a re-subscribe. Every `reauth` re-checks as a backstop for a lost event.
- If the database cannot answer, edits **pause** for that connection instead of disconnecting everyone.
- Document ids are generated by the server (96 random bits), so a client cannot squat a name or reopen a deleted document's old snapshot.

## 9. Load balancing and deployment

The app needs each document's clients on its owning instance. Measured with real HAProxy: least-connections alone sends the redirected retry to a random instance; cookie stickiness fixes redirects but costs a redirect on first contact; **hashing the `doc` query parameter with consistent hashing, with the redirect cookie as an override,** makes the right instance the normal case and survives instances being added or removed. `/healthz` is deliberately shallow (process up, not "dependencies up"): a check that probed Redis or Postgres would take every instance out of rotation during a dependency outage. The proxy tunnel timeout must exceed the WebSocket idle period.

**Graceful shutdown (drain).** On SIGTERM: (1) `/healthz` answers 503 and the instance stops opening documents it does not already serve (they get 503), while open documents keep working and keep accepting clients, because this instance still owns them; (2) after `SHUTDOWN_DRAIN` (default 5s, longer than HAProxy's 1s x 2 failed checks), the listener closes and every hub flushes, closes its clients with **1001** ("reconnect", not an empty close frame that browsers report as 1005), and only then releases its lease, so the next owner loads the final snapshot; (3) background workers (permission router, token cleanup) stop last, so revocations still reach connections during the drain. `Hub.Stop` waits until the close frames are written: without that the process exited first and clients saw 1006. A second signal skips the rest of the drain but still flushes. The platform's grace period must exceed `SHUTDOWN_DRAIN` + 20s.

## 10. Observability

- **Logs** tell the story of one event; **metrics** tell the shape of many.
- `log/slog` (Stage 16b), text or JSON (`LOG_FORMAT`), every line tagged with the instance; hub lines also carry `doc`, client lines `site` and `doc`. Levels: info for lifecycle, warn for degraded behaviour and drops, error for possible data loss, debug for every applied op.
- A **trace id** (128 random bits, `crypto/rand.Text`) is created in `Client.handle` for each client message, before anything can go wrong with it. It travels in the insert/delete request to the hub, is logged with every line about that op, is quoted in the error reply (the only place a client sees it), and crosses instances in the bus envelope **beside** the payload (`bus.Message{Payload, Trace}`, next to the origin id). *Changed from the original plan* of byte-splicing it into the bus copy: the hub sends the same bytes to local clients and to Redis, so a spliced id would have to be stripped again on the receiving instance before its clients see it; as transport metadata it needs no splicing or stripping. It is deliberately not the CRDT id `{Counter, SiteID}`: that names a character, and an undo's delete targets an existing character's id, so two messages would share it.
- Metrics (Prometheus, `obs/`, built in Stage 16a): hub queue depth (`weave_hub_blocked_senders`: senders *blocked* on the unbuffered channel, since `len(ch)` is always 0), queue wait (timed from *before* the send, so blocked time counts) and processing histograms, dropped clients by reason (`slow_client`, `slow_joiner`), ops by source and result, replication errors, snapshot flushes, open documents, connection outcomes, forced closes, permission re-checks, plus Go runtime and process metrics, and auth events (`weave_auth_events_total`, from a callback in `auth.Config` so `auth` does not import `obs`; refresh-token reuse has its own event because it signals a stolen token).
- **Cardinality discipline:** every label comes from a fixed set declared in `obs/`; no label carries a document, user or connection id. (The original spec labelled drops per connection, which creates a series per connection that never goes away; *which* client was slow is a question for the logs.) Series are created at 0 so the first occurrence of an event is visible to `increase()`. Each instance has its own registry, not Prometheus's global one, so tests do not collide.
- **Failure logging is rate-limited** (one line per second per cause, with a suppressed count) because an incident that logs 25,000 lines in seconds becomes a second incident.
- `/metrics` is served behind a bearer token (`METRICS_TOKEN`, compared in constant time) and/or on an internal listener (`METRICS_ADDR`); with neither, metrics are collected but not served. Alert rules separate "one slow client" from "overloaded hub" by comparing drops with queue wait.

## 11. Failure modes

| Failure | Behaviour |
|---|---|
| Slow client | Dropped when its outbound buffer fills; reconnects and re-syncs. Counted, with the document and client named in the log. |
| Redis down | Cross-instance replication and new leases stop; ticket redemption fails (new connections refused with 503-style errors); login limiter fails open. Existing single-instance editing continues. |
| Postgres down | Authorization cannot be answered: open connections pause edits rather than drop; new access checks fail closed. |
| R2 down | Flushes fail and are counted; edits stay in memory and are retried; a crash in that window loses the unsaved edits. |
| Instance crash | Unflushed edits since the last snapshot are lost; the lease expires; another instance becomes owner on next access. |
| Lost pub/sub message | Instances may diverge (section 6). Counted and alerted; not repaired. |
| Stolen refresh token | Detected on reuse; the whole family is revoked. |

## 12. Known limitations

1. At-most-once replication with no automatic repair (section 6).
2. Tombstones are never collected, so a heavily edited document only grows.
3. A document lives on one instance's memory while it is open; its size is bounded by that instance.
4. Alert thresholds and queue sizes are reasoned starting points, not tuned against production traffic.
5. Rate limiting and ticket redemption depend on Redis; limiter failure favours availability.
6. Tested with Go 1.22–1.24 in the sandbox; some older timing-sensitive tests fail under `-race` on a slow 2-CPU machine (reported in `STAGE-14`).
7. Not exercised on the real deployment: Upstash pub/sub pattern subscriptions, Render's single public port with the metrics token, a hosted Prometheus.

## 13. Decision index (where to read more)

| Decision | Document |
|---|---|
| Authentication design and token handling | `STAGE-11-authentication.md` |
| Authorization, link sharing, live revocation | `STAGE-12-authorization.md` |
| Load balancer choice and measurements, drain | Section 9; `deploy/haproxy/`; `shutdown_e2e_test.go` |
| Observability, trace ids, metrics, alerts, mutation results | `STAGE-14-observability.md` |

---

# Appendix: early design notes (Phases 1-2)

These are the original notes, unedited. They record how the hub design was reached. Some details (for example the "O(n) indexOf" limitation) describe the first implementation and have since been superseded by the sections above.

## The Less total order is the entire mechanism
Every replica, applying every op, uses the exact same deterministic rule (integrate) to decide where a character goes. There's no negotiation between replicas, no "last write wins" arbitration server — just pure math that happens to agree everywhere it's computed. That's what "conflict-free" actually means: not "conflicts don't happen," but "there's a provably unique right answer regardless of who computes it or in what order."

## Tombstones, not deletion.
LocalDelete never removes an Element from the slice — it just flags Deleted: true. Try to reason through why: if Alice deletes a character and Bob, concurrently, inserts something anchored to that same character's ID (LeftOrigin), Bob's op needs that ID to still exist in the structure when it arrives at Alice's replica, or integrate has nothing to anchor against. This is a real cost (tombstones accumulate forever in this simple version — production CRDTs eventually garbage-collect them once every replica has acknowledged seeing the delete, which is its own protocol).

## A known, deliberate limitation
ApplyRemoteInsert/ApplyRemoteDelete return an error if the referenced ID isn't found yet — this assumes causal delivery (an op never arrives before the op it depends on). Our WebSocket Hub actually does guarantee this for free, since TCP preserves order and the Hub broadcasts synchronously in receipt order. If you ever added multi-hub horizontal scaling (Phase 5 from the original roadmap) without care, this assumption could break, and you'd need either a buffering/retry mechanism or a vector-clock-based causal delivery layer. Good thing to mention if an interviewer asks "what would break at scale."

## O(n) indexOf
every insert/delete does a linear scan. Fine for a resume-project demo; a real implementation would use a balanced tree or skip list keyed by ID for O(log n). Worth flagging as a known scaling limitation you're aware of, not something you missed.

## we have two "users"- imagine them as two goroutines,or two threads, whatever — both mutating the same in-memory document, and it provably converges. What is missing that a network layer specifically has to provide?
the browser tab and go process are seperate address spaces, on posiibly seperate machines. Javascript running in the browser has no way to reach into another process's memory and call document.Insert(..) - the only thing it can do is produce bytes and hand them to the Os to transmit somewhere. 
so, the network layer is the bridge that lets a browser's "I typed a character" turn into a call on the *Document

## Now the next decision: we need some way for the browser to send those bytes to the server and get told what happened. The obvious first idea is plain HTTP — e.g. a POST /insert request per keystroke, server applies it, sends back a response. Given that the app needs tab A's edits to show up in tab B without tab B asking for them — what specifically does plain request/response HTTP fail to give here? state precisely what capability is missing
plain HTTP is client-initiated, request/response only — the server can never speak first. It can only reply to a request it already received. So tab B finding out about tab A's edit requires either:
-> tab B keeps sending "anything new?" requests over and over (polling), or
-> some other kind of connection where the server is allowed to push bytes to the client whenever it wants, unprompted.

## if we did go with option 1 (tab B polls every, say, 200ms asking "anything new?"), what goes wrong? two separate answers: one about user experience, one about server cost as the number of connected clients grows.
**UX**: it's not just "changes every 200ms" — it's bounded, non-zero latency baked into the protocol itself. Even in the best case, tab B waits up to 200ms; there's no way to make it instant without shrinking the interval, which directly fights the cost problem below.
**Server cost**: the server does N clients × 5 requests/sec worth of work even when nobody is typing at all. The cost scales with connected clients and elapsed time, not with actual edits. That's the real killer: it's wasteful proportional to idle time, not activity.

So plain HTTP polling gives the wrong invariant — cost tied to time, not tied to events. What we actually want is a channel where the server can push a byte to the client the instant something happens, and otherwise it costs nothing.

## what does a WebSocket connection gives, structurally, that plain HTTP doesn't, that specifically solves this?
one long-lived TCP connection, upgraded via an HTTP handshake, then both sides can write to it independently at any time without waiting for a request/response cycle. That's the structural fact underneath "bidirectional" — there's no more request/response pairing; sending and receiving are decoupled.

## Now we're at the server, and it has this open connection to tab A. Let's design the simplest possible thing that handles it: one goroutine per WebSocket connection, which in a loop does: read a message from the socket, process it, maybe write a response, repeat.what do you think breaks with one goroutine per connection, once the server also needs to push a message to that same client — e.g. tab B needs to be told "tab A just inserted a character," completely unprompted, while that one goroutine might currently be blocked doing something else?
a single goroutine can only be doing one blocking thing at a time. Since ReadMessage() blocks indefinitely (until the client sends something), and you also need to be able to write to the socket at an arbitrary moment triggered by someone else's edit, those two responsibilities can't share one goroutine without one blocking the other. So you split it: one goroutine whose only job is looping on ReadMessage() (commonly called readPump), and a second whose only job is pulling from a channel and calling WriteMessage() (commonly called writePump). Two blocking loops, running concurrently, each free to block on its own thing without stalling the other.
**WebSocket connection** actually is: one TCP connection, tied to one browser tab's JS context making one new WebSocket(...) call. If the same user opens the doc in two tabs, that's two separate WebSocket objects in two separate JS contexts, so the server sees two independent connections — two readPump/writePump goroutine pairs — even though it's "the same user" in some higher-level sense. The server, at the WebSocket layer, doesn't inherently know or care that they're the same human; it just sees two connections, same as if two different users had each opened the doc once.

## given that, when tab A's user types a character: does tab A itself need to receive that edit back over the WebSocket from the server, or does it already have it? Why might that matter for how the hub decides who to broadcast to?
optimistic local apply — tab A mutates its own local state immediately on keypress (so typing feels instant, zero latency), then separately tells the server so everyone else converges to the same state. The server doesn't need to "confirm" the edit back to its originator because the originator's local view is already correct — echoing it back would be redundant
## So now we have: readPump per connection reading raw messages, writePump per connection writing outgoing messages from a channel, and edits need to fan out from "whoever sent it" to "everyone else in the room, except the sender."Here's the next decision point,uppose readPump for tab A's connection just received "insert 'x' at position 5." Naive approach: that readPump goroutine itself, right there, calls document.Insert(...) directly on the shared *Document, and then loops over some list of all other connections and writes the update out to each of their writePump channels.What breaks with this, given you now have potentially many readPump goroutines (one per connection) all capable of doing this simultaneously?
Suppose the connection registry is literally a Go map[string]*Connection (or a slice) shared across all readPump goroutines.
## In Go specifically: what happens if one goroutine is doing for id, conn := range connections { ... } (iterating to broadcast) at the exact same instant another goroutine does connections[newID] = newConn (adding a new connection) — with no mutex protecting this map at all?
oncurrent read+write (or write+write) access to a plain Go map is something the Go runtime detects at runtime and responds to with fatal error: concurrent map read and map write (or concurrent map writes) — this kills the entire process immediately, not just that goroutine. It's not "maybe some users miss a message," it's "the whole server goes down."
This is exactly the kind of thing go test -race is built to catch.
**sync.RWMutex** gives you two different ways to lock:
-> .Lock() / .Unlock() — exclusive: while held, no other goroutine can hold any lock (read or write) on this mutex. Only one goroutine total, doing anything, at a time.
-> .RLock() / .RUnlock() — shared: multiple goroutines can hold an RLock simultaneously, as long as no one holds a .Lock(). It only blocks against a writer, not against other readers.
## Now think about your two operations on the connections map:
## Adding/removing a connection (a new tab joins, or one disconnects) — this mutates the map.
## Broadcasting — iterating over the map to write a message to every connection — this only reads the map, it doesn't add or remove entries.
## Given that distinction: which lock type should operation 1 use, and which should operation 2 use?
the operation 1 should use .Lock() and operation too RLock(), if we both used the .Lock() then only one goroutine will be able to read or write making the app slow and there is no real security issue in allowing two or more goroutines to only read the map at the same time
that's the real payoff of RWMutex over a plain Mutex: readers don't block each other, only a writer blocks everyone.
## So now, on paper, it looks like we have a complete solution:
-> *Document, mutated under its own mutex — safe.
-> Connections registry, an RWMutex-protected map — .Lock() to add/remove, .RLock() to iterate/broadcast — safe.
-> Each readPump, on receiving an insert, does: document.Insert(...) under the doc's mutex, then RLock()s the registry and broadcasts to everyone else.

## scenario: tab A and tab C both send an insert to the server at nearly the same instant — literally microseconds apart, two different readPump goroutines, each about to call document.Insert(...) under the doc's mutex. What, if anything, is nondeterministic about what happens next, and why might that matter even though we already proved the CRDT converges regardless of apply order?
Now think about what happens after each Insert returns, back in each readPump goroutine. Each one is about to broadcast its own edit to everyone else. Ask yourself: is there anything that forces tab A's readPump and tab C's readPump to broadcast in the same order relative to each other that their respective Insert calls actually completed in? Or could, say, tab A's Insert finish first (so it's "first" in true document order), but tab C's readPump just happens to get scheduled by the Go runtime to reach its broadcast call before tab A's readPump does?

## If that reordering can happen — what would a third tab, tab D, actually observe arriving over its WebSocket connection, in what order? And does that create a problem, given everyone's CRDT will still converge to the same final document eventually regardless of delivery order?
Think about what an RGA insert operation actually contains: typically something like "insert character X, positioned immediately after the element with ID P" (its anchor/parent in the CRDT's ordering). For document.Insert to apply that operation locally on tab D's browser (later tab D can also run a local CRDT, or even just for the server itself receiving remote ops later) — what does it need to already have in its own data structure, in order to resolve "immediately after P"?
Now apply that to the scenario: suppose tab C's edit inserts a character anchored to a character that tab A just inserted a moment earlier — i.e., C's op depends on A's op already existing. If, due to goroutine scheduling, tab D's readPump if C's broadcast reaches tab D before A's broadcast does (even though A's Insert completed first on the server), what happens when tab D tries to apply C's op, which references an anchor ID that tab D hasn't received yet?
## what does "anchor not found" actually mean for tab D's document state at that moment — does tab D crash, silently drop the op, or something else? And why does this matter even though the server's document is always internally consistent?
concrete failure mode, stated precisely: it's not about the server's document (that's fine, protected by its mutex, always consistent) — it's about causal delivery order to each client. An op that references anchor P must arrive at every client after the op that created P, or that client's local apply logic has nothing to attach to. Whether it literally crashes or just corrupts local state depends on how defensively ApplyRemoteInsert is written, but either way it's broken. 
So now — the actual fix, and this is the "why not simpler" moment for the hub itself. The problem we just found isn't really about locking the document or locking the registry — both of those are individually correct. The problem is that two independent goroutines, each holding their own lock briefly and then releasing it, give you no guarantee about the relative order in which their post-lock actions (the broadcasts) happen. Locking guarantees mutual exclusion during the critical section; it says nothing about ordering after you let go of the lock.
## Given that specific diagnosis — not "we need more locking," but "we need the broadcast order to match the apply order, guaranteed" — what's the actual mechanism that would force that?
A single goroutine, by definition, executes its own instructions one at a time, in program order — there's no concurrency within one goroutine. So if that one goroutine's loop is: receive an op from a channel → call Insert → broadcast the result → loop back and receive the next op, then whatever order ops arrive at that goroutine's inbound channel, that's the order they get applied and broadcast in — every single time, guaranteed, with zero extra locking logic needed to enforce it. Apply-order and broadcast-order become the same order, automatically, just because it's serialized through one processor.
It's called the single-writer principle (sometimes "single-writer, many-readers," or also  called an "actor" — this is literally the Actor model applied to one document). The core idea, stated generally: instead of protecting shared mutable state with locks that many goroutines fight over, we give exactly one goroutine ownership of the state, and everyone else communicates with it only by sending messages (here, via a channel). Since only the owner ever touches the state directly, there's no data race by construction — we don't need a mutex on the document or the registry at all, because nothing outside the owner goroutine ever reaches in. And as a free side effect, since messages are processed one at a time off a channel, you get a total order over all events for free — which is exactly the missing piece from the mutex-based design.
That's the hub. Let's name it precisely for our mental model: the hub goroutine owns the *Document and the connection registry outright — no mutex needed on either, because only the hub ever touches them. Every readPump, instead of calling Insert or iterating connections itself, just does one thing: send the parsed op onto the hub's inbound channel, and its job is done.
## In Go, does sending a value on a channel (ch <- value) copy the value onto the channel, or does it hand over a reference so the sender and the channel's receiver are pointing at the same underlying data? Does the answer change depending on whether we're sending a struct value, a pointer to a struct, or a slice?
Sending on a channel always copies the value you send — full stop, that's the semantic. The question is just: what is "the value" in each case?

-> Struct value (e.g. Op{...} sent by value): the entire struct gets copied — every field. If it's a big struct, that's an actual memory copy each time.
-> Pointer to a struct (*Op): the pointer gets copied (just an address, cheap), but both the sender and receiver now hold a pointer to the same underlying struct in memory. If either side mutates it after the send, the other side sees that mutation — because they're not looking at separate copies, they're looking at the same data through two different pointers.
-> Slice: this is the subtle one. A slice header itself (pointer to backing array, length, capacity) gets copied — but that header points at the same backing array. So if you send a slice and then the sender mutates elements in place (not reassigning the slice, but writing into existing indices), the receiver's copy of the slice header still points at the same backing array and would see those mutations too.
## So here's the concrete danger, tying this back to the hub design: suppose readPump builds an Op struct containing a []byte for the inserted text, and sends a pointer to that Op on the inbound channel to the hub. If readPump — after sending — reused that same struct's memory for the next incoming message before the hub goroutine got around to reading the first one, what could go wrong? And practically — would we need to send Op by value or *Op by pointer on the inbound channel to the hub, and why?
general rule of thumb: prefer sending by value when the data is small/immutable-in-practice, because it sidesteps any possibility of shared mutable state entirely — there's no way for the sender to corrupt something the receiver is looking at, since they're genuinely separate copies. we'd only reach for a pointer when the data is large enough that copying is expensive, or when we specifically want shared mutation semantics (rare, and usually a sign we should reconsider). For a small Op struct — an ID, a character, an anchor reference — copying is cheap and safety-by-construction wins.

Now let's close the loop on the other side of the hub. we've established: readPump sends an Op by value onto the hub's inbound channel. The hub goroutine receives it, calls Insert (no mutex needed, hub is the sole owner), and now needs to broadcast the result to every other connected client.

## the hub does not call conn.WriteMessage() directly on each client's socket itself. Why not? If the hub goroutine, after computing the broadcast, looped over the registry and itself called WriteMessage() on, say, 500 connected clients' sockets one at a time — what does that cost the hub, and what does it put at risk, given the hub is also the only goroutine allowed to process the next incoming insert from anyone?
WriteMessage() isn't instant — it's a blocking network I/O call. If even one of those 500 clients has a slow or flaky connection (bad wifi, a laggy mobile connection, whatever), the hub's loop stalls on that one client while calling WriteMessage() to it — and remember, the hub is a single goroutine, so while it's blocked writing to client #217, it cannot receive the next inbound Op from anyone, cannot process it, cannot broadcast it. One slow client would freeze the entire document for every user, not just for itself.

## So the fix has to be: the hub never does blocking I/O itself. what does the hub do with each client's outbound message instead of calling WriteMessage() directly?. Which goroutine actually owns the responsibility of calling WriteMessage() on a given client's socket, and how does the hub hand a message off to it without blocking?
each connection has its own writePump goroutine, reading from its own outbound buffered channel, whose entire job is to call WriteMessage() on that one client's socket. That already exists per-connection. So the hub's job on broadcast is simply: for each of the 500 clients in the registry, do clientOutboundChannel <- message — a channel send, not a socket write. That's fast (memory operation), non-blocking-ish, and lets each client's own writePump handle the actual slow network I/O independently, in parallel, on its own time.
Suppose client #217's writePump goroutine is stuck — maybe that specific TCP connection is congested and WriteMessage() is taking a long time to even accept more data. Meanwhile the hub keeps broadcasting new ops rapidly, doing client217OutboundChannel <- message each time.

## if that channel has a fixed buffer size, what happens on the send once the buffer is completely full and writePump still hasn't drained it? Does ch <- message return immediately, block, or something else — and if it blocks, what does that do to the hub, given the hub is still the single goroutine responsible for every other client too?
ch <- message on a full buffered channel blocks the goroutine attempting the send until there's room (i.e., until writePump drains at least one item). The hub is the one executing clientOutboundChannel <- message for client #217. So if #217's writePump is stuck/slow and its buffer fills up — the hub itself blocks on that send.

## Given that this is a real risk — one slow client's writePump backing up shouldn't be allowed to freeze the whole hub — what are some options for how the hub should handle a send to a full outbound channel?
Go's select statement lets you attempt a channel operation without committing to blocking on it, by giving it an alternative. Specifically:
//
go
select {
case clientOutboundChannel <- message:
    // sent successfully
default:
    // channel wasn't ready to accept immediately — do something else instead
}
//
The default case fires immediately if the send in the first case can't proceed right away (buffer full) — instead of the goroutine blocking and waiting. This is the "non-blocking send" pattern.
## if the hub uses this select/default pattern for every broadcast send, and it hits default for client #217 (buffer full, client can't keep up) — what do you think is the right thing to do in that default branch? "drop the client" — is that the right call immediately, on the very first full buffer, or does that seem too aggressive? What's the tradeoff between "drop immediately" and "silently skip this one message and let the client fall behind"?
drop-on-first-full-buffer is too trigger-happy — a client with a momentarily slow network blip (one delayed TCP ACK, a brief wifi hiccup) gets kicked even though it would've caught up fine a moment later. That's a bad user experience for a transient, common condition.

The usual real-world answer sits between two ideas: treat a full buffer as a symptom, not an instant verdict. Common approaches (and this is genuinely a design choice, not one "correct" answer):

-> Drop the connection, not the client's data — close the WebSocket and let the client's own reconnect logic re-establish and resync (we already have "full-doc sync on connect", so a fresh connection self-heals). This is actually less scary than it sounds because we built resync-on-connect already.
-> Drop the oldest/newest queued message and keep going (lossy), relying on the fact that the protocol should periodically resync full state anyway.

Either way, notice the pattern: the hub's send is select+default-guarded so it never blocks, and the consequence of a full buffer is handled as a policy decision made instantly and cheaply (close connection, or drop a message) — never by making the hub itself wait.

## Architecture
**Hub**: one goroutine, sole owner of *Document and the connections registry — no mutex on either, because nothing else ever touches them. It has one inbound channel (many senders — every readPump — one receiver: the hub itself). Loop: receive an Op → document.Insert(...) → for each other client in the registry, non-blocking-send (select/default) the result into that client's own outbound channel.
**Per connection (one pair per WebSocket, so one pair per browser tab)**: a readPump goroutine that blocks on conn.ReadMessage(), parses whatever comes in, and sends the resulting Op into the hub's shared inbound channel. A separate writePump goroutine that blocks on receiving from its own dedicated outbound channel (which only the hub writes into), and calls conn.WriteMessage() to push that out to the browser.

this pattern — single-writer hub, per-connection reader/writer goroutine pairs, registry owned solely by the hub