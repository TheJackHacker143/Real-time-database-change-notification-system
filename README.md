# Realtime Orders — Push Updates on DB Change (No Client Polling)

A backend service that watches an `orders` collection and pushes every
insert / update / delete to connected clients in real time, using
**MongoDB Change Streams** + **Socket.io**. No client ever polls the server.

---

## 1. Approach

### The core idea

Instead of clients repeatedly asking "anything new?", the **database itself
tells the server** the instant a write happens, and the server immediately
**pushes** that change down an already-open connection to every client.

```
 Client A  ⇄ (WebSocket) ⇄
 Client B  ⇄ (WebSocket) ⇄   Node.js server  ⇄  MongoDB Change Stream  ⇄  orders collection
 Client C  ⇄ (WebSocket) ⇄
```

1. **MongoDB Change Streams** open a live cursor over the collection's oplog
   (the internal write-ahead log MongoDB uses for replication). Any insert,
   update, replace, or delete on `orders` is emitted as an event on this
   cursor — within milliseconds, with no polling query ever issued.
2. **Socket.io** keeps a persistent WebSocket connection open with every
   browser/CLI client. When the change stream emits an event, the server
   immediately `io.emit()`s it to all connected clients.
3. Clients hold a local, always-in-sync copy of the order list and just
   re-render whatever changed — no re-fetching the whole table.

### Why Change Streams instead of polling

| Approach | Latency | DB load | Complexity |
|---|---|---|---|
| Client polls `GET /orders` every N sec | Up to N sec stale | Grows with `clients × 1/N`, even when nothing changed | Low, but wasteful |
| Server polls DB, pushes via WebSocket | Up to N sec stale | One query per poll interval, but still wasted when idle | Medium |
| **Change Streams → push (this project)** | **Milliseconds** | **Zero idle load** — the stream is event-driven, not timer-driven | Medium, but no custom polling/diffing logic to maintain |

Polling forces a trade-off between freshness and load: poll faster and you
hammer the DB for nothing most of the time; poll slower and updates feel
laggy. Change Streams remove that trade-off entirely — the server is
notified only when something actually happened.

### Why MongoDB specifically (vs Postgres/MySQL)

The same *pattern* (DB → push, no polling) is possible on any of the three,
but the native tooling differs a lot:

- **MongoDB Change Streams** (used here): first-class driver API, delivers
  the full changed document plus a diff of exactly which fields changed,
  survives server restarts via **resume tokens**, and requires no extra
  moving parts beyond a replica set (which is one flag away, even for a
  single local node — see `docker-compose.yml`).
- **Postgres**: `LISTEN/NOTIFY` + a trigger on `orders` that does
  `NOTIFY orders_channel, payload` on every write. Very lightweight, but
  payloads are capped at 8000 bytes and NOTIFY delivery is fire-and-forget
  (no resume token, so a disconnected listener silently misses events).
- **MySQL**: has no built-in pub/sub. The real equivalent is reading the
  **binlog** via a CDC tool like **Debezium** (which itself publishes to
  Kafka), or falling back to triggers that write into an `outbox` table
  which something else has to poll — noticeably more infrastructure for
  the same result.

Given the assignment allows a free choice of DB, MongoDB Change Streams
gave the cleanest, least-moving-parts implementation of "push on write,"
which is why it was chosen over Postgres or MySQL here.

### Scalability considerations

- **One change stream feeds N clients.** Adding clients doesn't add DB
  load — the stream is opened once per server process, not once per
  client.
- **Multiple server instances**: if this were deployed behind a load
  balancer with several Node.js instances, Socket.io needs a shared
  adapter (e.g. `@socket.io/redis-adapter`) so a client connected to
  instance A still receives events picked up by instance B's change
  stream. Only one instance needs to actually run the change stream if
  it republishes through Redis pub/sub to the others.
- **Resume tokens**: `changeStreamService.js` tracks the last-seen
  `_id` (resume token) from each event. If the process restarts, passing
  that token back into `Order.watch()` via `resumeAfter` replays any
  writes that happened while the service was down, instead of losing
  them — this matters for correctness, not just uptime.
- **Backpressure**: Socket.io buffers per-socket; a slow client doesn't
  block the change stream or other clients from receiving updates.
- **Targeted rooms over broadcast**: this demo broadcasts every change to
  every client (`io.emit`) since the assignment is about the core
  mechanism, not access control. In production, clients would `socket.join()`
  a room scoped to what they're allowed to see, and the server would
  `io.to(room).emit(...)` instead, so updates aren't fanned out to clients
  who shouldn't see them.

### Correctness details

- `fullDocument: 'updateLookup'` is passed to `watch()` so **update**
  events include the entire current document, not just the diff — the
  client always has enough to render the row without a follow-up fetch.
- `updateDescription.updatedFields` is also forwarded, in case a client
  wants to highlight *which* field changed (e.g. flash just the status
  badge).
- **Delete** events never include a full document (it's gone) — only the
  `_id`, which is exactly what a client needs to remove the row.
- The REST endpoints (`GET/POST/PUT/DELETE /api/orders`) exist purely as a
  convenient way to write to the collection for testing. The real-time
  path does not depend on them — a write made directly in `mongosh`, by
  the included simulator script, or by a completely different service
  reaches clients exactly the same way.

---

## 2. Project structure

```
realtime-orders/
├── server.js                     # Express + Socket.io bootstrap
├── config/db.js                  # Mongoose connection
├── models/Order.js                # orders schema (customer_name, product_name, status, updated_at)
├── services/changeStreamService.js # Change Stream -> io.emit bridge (the core logic)
├── scripts/simulate.js            # writes random inserts/updates/deletes for demoing
├── public/index.html              # live dashboard client (plain HTML/JS + Socket.io client)
├── docker-compose.yml             # single-node Mongo replica set for local dev
└── .env.example
```

---

## 3. How to run it

### Prerequisites
- Node.js 18+
- Docker (for the easiest Mongo replica-set setup) — or any MongoDB 5+
  replica set you already have access to (e.g. a free MongoDB Atlas
  cluster, which is *always* a replica set out of the box).

### Step 1 — start MongoDB as a replica set

```bash
docker compose up -d
# first time only: initialize the replica set
docker exec -it realtime-orders-mongo mongosh --eval "rs.initiate()"
```

> Using Atlas instead? Just put your Atlas connection string in `.env` —
> it's already a replica set, so skip this step entirely.

### Step 2 — install dependencies & configure env

```bash
npm install
cp .env.example .env
# edit .env if your Mongo URI/port differs
```

### Step 3 — start the server

```bash
npm start
# Server listening on http://localhost:4000
```

### Step 4 — open the live dashboard

Open **http://localhost:4000** in a browser (open it in two tabs to see
both update simultaneously).

### Step 5 — trigger some changes

Either run the simulator to generate random writes automatically:

```bash
npm run simulate
```

...or hit the REST API directly, e.g.:

```bash
curl -X POST http://localhost:4000/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_name":"Jagan","product_name":"Keyboard","status":"pending"}'
```

Watch the dashboard update instantly — no refresh, no polling.

---

## 4. What to look at in the code (for review)

- `services/changeStreamService.js` — the entire real-time mechanism
  lives here. Everything else is plumbing around it.
- `public/index.html` — shows the client is push-only: it fetches an
  initial snapshot once on load, then only ever reacts to
  `socket.on('order:change', ...)`, never re-polls.

---

## 5. Possible extensions (not implemented, noted for completeness)

- Auth-scoped rooms instead of global broadcast.
- `@socket.io/redis-adapter` for multi-instance horizontal scaling.
- Persisting the resume token to disk/Redis so a restart replays missed
  writes automatically instead of just being resumable in-memory.
- Client-side reconciliation for the (rare) case of a missed event, e.g.
  periodic lightweight checksum instead of full polling.
