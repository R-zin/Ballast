# ballast architecture

This is the design the code is built against, and the reasons behind it.

## 1. Scope

ballast accepts HTTP/1.1 and cleartext HTTP/2 (prior knowledge, "h2c") on one port, picks an
upstream adaptively, and streams the exchange through without buffering whole bodies.

Deliberately out of scope: TLS termination, WebSocket/`CONNECT` upgrades, and caching. Browsers only
speak HTTP/2 over TLS, so they will use HTTP/1.1 here.

## 2. Repository layout

```text
ballast/
├── Cargo.toml                  dependencies, lint policy, profiles
├── ballast.toml                annotated sample config
├── clippy.toml                 lets tests (only) unwrap
├── README.md                   what it is, results, how to run and profile it
├── docs/
│   ├── ARCHITECTURE.md
│   └── book.toml, guide/       the user guide, built with mdBook
├── src/
│   ├── main.rs                 CLI, runtime, signals
│   ├── lib.rs                  module tree; lets tests run the proxy in-process
│   ├── config.rs               schema and validation
│   ├── reload.rs               SIGHUP + file-poll reload task
│   ├── signals.rs              termination and hangup, with Windows stand-ins
│   ├── error.rs                ProxyError -> status code, ConfigError
│   ├── state.rs                Snapshot (routes + pools), rebuild on reload
│   ├── upstream.rs             Upstream: address, client, live atomics
│   ├── client.rs               connections to an upstream, and sending a request over one
│   ├── sync.rs                 CachePadded, InFlightGuard, 32-bit ms clock
│   ├── health.rs               probe tasks and their supervisor
│   ├── proxy/
│   │   ├── mod.rs
│   │   ├── server.rs           accept loop, connection cap, drain
│   │   ├── handler.rs          the request pipeline in section 3
│   │   ├── headers.rs          hop-by-hop stripping, X-Forwarded-*
│   │   ├── body.rs             TrackedBody: carries RAII guards to end of body
│   │   └── exchange.rs         what each exchange says about its upstream
│   ├── balancer/
│   │   ├── mod.rs              the three algorithms and their shared rotation
│   │   └── ewma.rs             packed atomic latency average
│   ├── middleware/
│   │   ├── mod.rs
│   │   ├── rate_limit.rs       bounded, sharded token buckets
│   │   └── circuit_breaker.rs  packed-word state machine
│   ├── metrics/
│   │   ├── mod.rs              counters, and the guard that counts each request
│   │   ├── histogram.rs        log-linear atomic histogram
│   │   ├── prometheus.rs       text exposition
│   │   └── sampler.rs          1 Hz windowed RPS and percentiles
│   └── dashboard/
│       ├── mod.rs              admin listener and routes
│       └── index.html          embedded with include_str!
├── tests/                      common/ (mock upstreams), proxy, shutdown, binary, balancing,
│                               resilience, retries, metrics, and the examples in the guide
├── examples/mock_upstream.rs   fake upstreams with switchable failures
├── benches/                    k6 scripts, their config, and run.sh to run them
│   └── compare/                the same load on other proxies, and run.py to run it
├── site/                       the launch page: static files, no build step
└── .github/workflows/
    ├── ci.yml                  fmt, clippy, test, k6 regression gate
    └── docs.yml                builds the guide, and publishes it from main
```

The balancer matches on an enum rather than using `Box<dyn Balancer>`: the set of algorithms is
closed, and all three share one rotation helper, so a trait would add indirection and no flexibility.

## 3. Request lifecycle

```text
 client
   │  TCP
   ▼
┌─ accept loop (1 task) ─────────────────────────────────────────────────────────┐
│ 1. Semaphore(max_connections).acquire().await   <- BEFORE accept(), so excess  │
│ 2. listener.accept()                               clients wait in the kernel  │
│ 3. JoinSet::spawn(connection task)                 backlog and cost us no heap │
└───────────────┬────────────────────────────────────────────────────────────────┘
                ▼
┌─ connection task (1 per socket) ───────────────────────────────────────────────┐
│ hyper-util auto::Builder: sniffs h1 vs h2, enforces header_read_timeout,       │
│ buffer caps, stream cap. HTTP/2 multiplexes many requests in here.             │
└───────────────┬────────────────────────────────────────────────────────────────┘
                ▼  per request
   (a) rate limit      sharded Mutex<HashMap>          ── empty ────► 429 + Retry-After
                │
   (b) admission       Semaphore(max_in_flight)        ── full ─────► 503 (shed, no queue)
                │         .try_acquire()
   (c) route           ArcSwap<Snapshot>.load()        ── no match ─► 404
                │         clones the Arc<Upstream> out; guard is dropped before any .await
   (d) pick upstream   first any circuit due a probe,  ── none ─────► 503 + Retry-After
                │         else rr | least_conn | ewma over
                │         healthy && circuit closed
   (e) take guards     circuit Permit: a load; a CAS only when half-open
                │      InFlightGuard: fetch_add(1)
   (f) forward         timeout(response_timeout, client.request(..))
                │                                      ── connect ──► 502 ┐ counted as
                │                                      ── timeout ──► 504 ┘ breaker failures
   (g) record          breaker outcome, EWMA sample, latency histogram
                │
   (h) retry?          failed, repeatable, and another ── yes ──────► back to (d), without
                │         upstream is left                            those already tried
   (i) stream body     TrackedBody { inner, guards }
                │         chunk by chunk; upstream is read only as fast as client drains
                ▼
   end of body, error, or client disconnect ─► guards drop ─► counters released once
```

Two details carry most of the correctness:

- **Guards travel with the response body.** Releasing the in-flight count when headers arrive would
  make an upstream streaming 64 MiB look idle to the balancer. Moving the guard into the body also
  makes cancellation correct for free: hyper drops the body, `Drop` runs, the count goes down.
- **(a) comes before (b).** Otherwise one abusive client could hold admission slots that belong to
  everyone, only to be told 429.

## 4. Shared state

```text
                         Arc<AppState>   (one per process, cloned into every task)
                                │
   ┌──────────────┬─────────────┼────────────────────┬─────────────────────┐
   ▼              ▼             ▼                    ▼                     ▼
 Semaphore     Semaphore   ArcSwap<Snapshot>    RateLimiter            Metrics
 connections   in-flight        │               Box<[Mutex<Shard>]>    [AtomicU64] counters
                                │                 HashMap<IpKey,        + histograms
                                │                   Bucket>  bounded        │ read at 1 Hz
      writer: reload task ──────┤                      ▲                    ▼
      (store whole new value)   │                      │               sampler task (sole writer)
                                ▼                 sweeper task              │
                    Snapshot (immutable)          (TTL eviction)            ▼
                    ├─ routes: Vec<Route>                              ArcSwap<Stats>
                    └─ pools:  Vec<Arc<Pool>>                          read by admin listener
                               ├─ cursor: AtomicUsize      (round-robin)
                               └─ upstreams: Vec<Arc<Upstream>>
                                              │
        A reload builds new Upstreams, but one with the same pool and address INHERITS its
        predecessor's live atomics (behind their own Arc), so counts, latency history and
        breaker state survive a config edit. It also inherits the client and its warm
        connections, unless the edit changed a setting the client is built from.
                                              │
                                              ├─ in_flight: CachePadded<AtomicUsize>
                                              ├─ ewma:      CachePadded<AtomicU64>   packed
                                              ├─ breaker:   AtomicU64                packed
                                              ├─ healthy:   AtomicBool   <- its probe task only
                                              └─ client:    Mutex<Vec<idle connection>>

 shutdown:  watch::Sender<bool> ──► accept loop, reload, probes, sweeper
            after the drain          ──► sampler, admin listener
```

### Why each primitive

| State | Primitive | Why this one | Rejected |
|---|---|---|---|
| Config, routes, pools | `ArcSwap<Snapshot>` | Read on every request, written a few times a day. Readers never block, and always see one consistent config. | `RwLock`: every read writes the lock's cache line, so it stops scaling with cores. |
| Round-robin cursor | `AtomicUsize::fetch_add` | One instruction, no retry loop. Wrapping at `usize::MAX` skews one pick. | `Mutex<usize>`; CAS loop. |
| In-flight count | `AtomicUsize` + RAII guard | Exact under cancellation, because `Drop` is the only decrement. | Manual decrement: leaks on early return or disconnect. |
| EWMA latency | `AtomicU64` = `f32` latency, `u32` ms timestamp | Value and timestamp must change together. One word plus a CAS loop gives that with no torn reads. | Two atomics (tearable); `Mutex` (would be fine, but read by every pick). |
| Circuit breaker | `AtomicU64` = 2-bit state, 30-bit epoch, 32 bits owned by the state (failure count, opening time, or probe counts) | A transition is one CAS, so exactly one thread trips or closes it. The epoch discards results of requests that began before the last transition. | Separate atomics: "Open" could be visible before its timestamp. |
| Health flag | `AtomicBool`; streak counters are plain locals | One writer (the probe task), so counters need no synchronization at all. | Shared counters. |
| Rate-limit buckets | 64 × `std::sync::Mutex<HashMap>` | See below. | `DashMap`; `tokio::sync::Mutex`. |
| Global limits | `tokio::sync::Semaphore` | Async wait for connections; `try_acquire` for requests. Permits are RAII. | Counter plus `Notify`. |
| Metrics | `AtomicU64` arrays, never reset | Independent monotonic counts. Readers take differences, so scrapes, samples and requests cannot disturb each other. | Channel to an aggregator: would need bounding, then dropping. |
| Dashboard stats | `ArcSwap<Stats>` | One task computes; any number of dashboards read without touching the hot path. | Computing percentiles per HTTP poll. |

**Rate limiter: sharded locks over `DashMap`.** `DashMap` is itself a sharded lock, but it has no
capacity bound, and checking `len()` before insert both locks every shard and races. Owning the
shards lets each enforce its own cap in the critical section it already holds, and saves a
dependency. The section is a hash lookup plus arithmetic and never crosses an `.await`, so a
`std` mutex is right. 64 shards keep collisions rare at realistic core counts.

**Not everything is lock-free.** Each upstream's idle connections are a `Vec` behind a `Mutex`. It is
held for one push or pop, and contended only by requests to the same upstream.

### Memory ordering

Counters, the cursor, the EWMA word, and the health flag use `Relaxed`: each is self-contained and
nobody reads other memory on the strength of its value. That includes the breaker, because packing
puts everything it protects *inside* the atomic word. Publishing pointers to newly built data does
need release/acquire, and `ArcSwap` does that internally.

`CachePadded` is a 10-line `#[repr(align(128))]` newtype. It stops one upstream's counter updates
from invalidating the cache line that holds its neighbour's.

### Accepted races

- **Pick, then increment, is not atomic.** Concurrent requests can choose the same "least loaded"
  upstream. The error is at most about one request per worker thread and self-corrects on the next
  pick. Making it atomic would serialize every request.
- **Metrics scrapes are not a consistent cut.** Counters may differ by requests that finished during
  the scrape. Histogram `_count` is summed from the buckets, so each histogram agrees with itself.

## 5. Balancing rules

- **EWMA score** = `latency × (in_flight + 1)`, lowest wins, with weight `1 - e^(-Δt/τ)` so that
  smoothing depends on elapsed time and not on request rate.
- **Latency runs from the end of the upload to the response headers**, so neither large downloads
  nor slow uploads look like slow servers.
- **Decay applies on read too.** Otherwise an upstream that was once slow gets no traffic, hence no
  new samples, and is never forgiven.
- **Failures count as slow.** An upstream returning instant 500s has excellent latency; without a
  penalty sample (the response timeout), EWMA would send it everything.
- **Clients that give up leave a sample as well**, as a lower bound that can only raise the estimate.
  If clients time out before ballast does, it is the only evidence that an upstream became slow.
- **Unmeasured upstreams** start from the pool's average, not zero, so a newcomer is not flooded.
- **Near-ties are ties.** Scores within 25% of the best, after adding 1 ms to every latency, share
  traffic in rotation. Strictly taking the minimum sent 299 of 300 sequential requests to one of
  three identical servers, because its first sample happened to be the best.
- **Rotation counts eligible upstreams only.** Skipping to the next eligible one would give the
  neighbour of a dead or slow upstream double load.

### Whose fault was it?

Scores steer everyone's traffic, so one client must not be able to ruin them. `exchange.rs` watches
the request body as it streams through and knows whose turn it is:

| What happened | Client gets | Upstream's record |
|---|---|---|
| Deadline passed while waiting for the client's body | 408 | unchanged |
| Client's body broke off | (gone) | unchanged |
| Deadline passed otherwise | 504 | failure |
| Connection failed or broke | 502 | failure |
| Upstream answered 5xx | that response | failure |

### Retries

A request whose upstream failed, as defined in the table above, goes to another one.

- **Only if repeating it is harmless and possible:** the method is idempotent (RFC 9110 §9.2.2), and
  there is no body. Bodies are streamed, so there is nothing left to send a second time.
- **Never to the same upstream twice,** and at most `max_retries` times. Without another one that
  accepts traffic, the client gets the failure that there was.
- **Each try has the whole response timeout.** A client may therefore wait for
  `(max_retries + 1) × response_timeout_ms`.
- **Each try is judged like any other request.** Retries hide failures from clients, not from the
  breaker, the latency average, the metrics or the log.
- **No storm.** In the worst case, when everything fails, the load on the upstreams is multiplied by
  `max_retries + 1`. That lasts until the circuits open, which more failures only bring forward.
- **A retry does not advance the rotation.** It would otherwise take the good upstream's turn, and
  with two upstreams the failing one would be first in line for every request.

### Connections to upstreams

A pooling client normally gives every connection a task. A request is handed to that task, and the
response is handed back: two wake-ups, and two trips through the scheduler. Most requests gain nothing
from that, because a small exchange is one write and one read. Doing without, along with a few smaller
savings, cut ballast's CPU time per request by a third.

`client.rs` therefore drives an HTTP/1.1 connection from the task that serves the client:

- **The response has arrived completely with its headers:** the connection goes straight back to the
  idle list. Small responses with a `Content-Length` nearly always take this path.
- **Anything is still on its way, in either direction:** the connection gets a task after all, and
  returns to the list when the exchange is over. Without one, a client that does not read its
  response would also block its own upload.
- **An idle connection is not watched.** If the upstream has closed it, the next request finds out
  before anything has been written, and hyper gives the request back for the next connection. A sweep
  every 5 s closes those, and the ones unused for 50 s.

HTTP/2 upstreams use hyper-util's client. All requests share one connection, which needs its own task.

### Health checks

One probe task per upstream, using a fresh connection each time, since a pooled one can outlive a
server's ability to accept. Any 2xx passes. Upstreams start as `Unknown`, which accepts traffic; the
first probe runs at once and decides alone, and later changes need a streak. A reload restarts the
probes but keeps the verdicts. If every upstream is unhealthy, clients get 503.

### Circuit breaking

- **Trips on consecutive failures**, as defined in the table above. Any success resets the count.
- **Neutral outcomes stay neutral.** Slow or aborted uploads and clients that hang up neither trip
  nor reset anything. A half-open probe that ends this way gives its slot back.
- **Probes bypass the balancer.** Scores remember the failures that opened the circuit: EWMA would
  avoid the upstream for about a minute after a 10 s outage. Requests go to a circuit that is due
  for probing first, at most `half_open_probes` at a time.
- **Closing a circuit clears the latency average**, for the same reason.
- **There is always room for one probe** when none is running. Otherwise lowering
  `half_open_probes` by reload could leave a half-open circuit that nothing moves on.
- **`Retry-After`** on the resulting 503 is the time until the first circuit admits a probe.

### Timeouts

| Setting | Scope | Covers | Result |
|---|---|---|---|
| `connect_timeout_ms` | pool | TCP connect, shared among the addresses a name resolves to | 502 |
| `response_timeout_ms` | pool, or per route | from dispatch to response headers, including DNS and connect | 504 |
| `header_read_timeout_ms` | server | receiving request headers; idle keep-alive | connection closed |

## 6. Observability

The admin listener serves three views of the same counters: `/metrics` (Prometheus, rendered from
live values per scrape), `/api/stats` (JSON, recomputed once per second) and `/` (the dashboard,
which polls the JSON). It has its own port, so no path of an upstream is ever shadowed.

**What is counted.**

- **Requests** by status class, exactly once each, when the response headers are ready. Counting
  happens in a guard's `Drop`: when a client disconnects, hyper drops the request's future wherever
  it is suspended, and code after an `.await` would never run. Such requests count as `aborted`.
- **Proxy errors** by reason, for responses ballast generated itself. They tell an upstream's own
  500 from a 502 caused by ballast failing to reach it.
- **Latency** from the end of the request to the upstream's response headers, or to its failure.
  Only outcomes that were the upstream's doing are included. A flood of instant 429s would otherwise
  pull the median towards zero, and slow uploads would push it up. Timeouts are included, since
  somebody did wait for them.

**Histogram.** Log-linear with 16 buckets per power of two: percentiles are within about 3% from 1 µs
to an hour, in 3.7 KiB. `/metrics` exports the powers of two from 128 µs to 33.6 s, because those are
bucket bounds, so the exported counts are exact.

**Rates and percentiles** compare the counters now with those of 10 s ago. `/metrics` has them as
gauges and a summary for convenience. Across several instances, use the counters and the histogram
with `rate()` and `histogram_quantile()` instead: percentiles cannot be averaged.

**Labels come from the config only,** never from requests, so the number of series is fixed. Even
the status code is reduced to its class.

**The dashboard** is one HTML file compiled into the binary. A `Content-Security-Policy` forbids it
to load anything from anywhere else.

## 7. Memory bounds

Everything that can grow with traffic has a cap and a defined behaviour at the cap.

| Resource | Bound | At the limit |
|---|---|---|
| Connections | `max_connections` | wait in kernel backlog |
| Kernel accept backlog | 4096, clamped to `net.core.somaxconn` | SYN dropped, client retries after 1 s |
| In-flight requests | `max_in_flight_requests` | 503 immediately, never queued |
| HTTP/2 streams per connection | `h2_max_concurrent_streams` | client must wait (protocol) |
| Body bytes in transit | `max_buffer_bytes` per direction | reads stop; TCP / h2 flow control pushes back |
| Request headers | same buffer (h1), 16 KiB list (h2) | connection or stream rejected |
| Rate-limit entries | `max_tracked_clients` | shared overflow bucket (below) |
| Idle upstream connections | `max_idle_connections` per upstream | closed |
| Retries | `max_retries` per request | the client gets the last failure |
| Admin connections | 256 | wait in kernel backlog |
| Dashboard history | 120 points | oldest dropped |
| Percentile windows | 11 histogram copies, 40 KB per upstream | oldest dropped |
| Metric series | labels come from config only, never from request data | cannot grow |

**Estimate with the sample config.** A request holds up to 4 buffers (read and write, on each
side): `4096 × 4 × 64 KiB = 1 GiB`. Connections that are still sending headers hold up to
`10,000 × 64 KiB ≈ 625 MiB`. So a hostile worst case is about 1.6 GiB plus small per-task overhead,
while idle connections cost far less. Measured over HTTP/1.1: 13.6 KiB for each of 5,000 silent
connections, and 259 KiB for each of 1,000 clients that asked for 64 MiB and never read it, which is
the 4 buffers plus the connection itself. hyper's HTTP/2 defaults (1 MiB server and 2 MiB client stream
windows) would allow many times more, which is why ballast sets every one explicitly.

**What small windows cost.** A stream can move at most one window per round trip, so 64 KiB caps a
single HTTP/2 stream at about 1.3 MB/s over a 50 ms path. Raise `max_buffer_bytes` for bulk transfer
over long links. An HTTP/2 peer that leaves Nagle's algorithm on suffers even locally: its last
partial segment waits for a delayed ACK, about 40 ms per window. ballast sets `TCP_NODELAY` on both
of its own sides.

**When the rate-limit table is full.** Clients already tracked are unaffected. New ones in that
shard share one overflow bucket. Evicting live entries would let an attacker with many addresses
flush the table to reset their own bucket; admitting untracked clients freely would disable the
limiter exactly when it is needed. The cost: during such a flood, new legitimate clients share the
attacker's allowance.

The table itself is small: 65,536 clients at 32 bytes each, plus hash map slack, is about 4 MiB.

**TTL eviction loses nothing.** A bucket idle for longer than `burst / rate` has refilled, so it is
identical to no bucket. Validation requires the TTL to be at least that long.

## 8. Reload and shutdown

**Reload.** `SIGHUP` or a content change triggers read → parse → validate → build → `store`. Any
failure logs the reason and keeps the running config. A polled change is applied once two
consecutive polls agree, because a half-written file can be valid TOML that merely lacks its last
routes. Polling the file, rather than using inotify,
avoids a dependency and handles editors and Kubernetes, which replace files instead of writing them.
`[server]`, `[admin]`, `[reload]` and `[limits]` are fixed at startup; changing them
logs a warning. Requests in progress finish on the upstream they started with.

**Shutdown.** On `SIGINT`/`SIGTERM`:

1. The accept loop exits and drops the listener, so new connections are refused.
2. `GracefulShutdown` sends HTTP/2 `GOAWAY` and disables HTTP/1.1 keep-alive.
3. In-flight requests get up to `drain_timeout_ms`.
4. Whatever remains is aborted through the `JoinSet`.
5. The admin listener goes last, so the drain can be watched to its end. Then the process exits.

## 9. Checked before relying on it

A throwaway spike against hyper 1.13.1 and hyper-util 0.1.23 confirmed:

| Assumption | Observed |
|---|---|
| `header_read_timeout` covers a client that never sends a byte | closed at the timeout |
| ... and one that stalls partway through the HTTP/2 preface | closed at the timeout |
| ... and an idle HTTP/1.1 keep-alive connection | closed at the timeout |
| A guard inside the body is held while the client stalls | in-flight stayed 1 |
| ... and released when the client disconnects | in-flight returned to 0 |
| Graceful drain lets an in-flight h2c request finish | 200, complete body |

`client.rs` depends on one more, which its tests check: hyper returns a request that it has not begun
to write when the connection turns out to be closed.

## 10. Known limitations

- An idle HTTP/2 client that answers keep-alive pings keeps its connection slot indefinitely.
- The client IP is the TCP peer. Behind another load balancer all traffic would share one bucket;
  a trusted-proxy setting would be needed first.
- A client that reads its response extremely slowly keeps its in-flight slot. Nothing times out a
  stalled body, only headers.
- The response timeout runs until upstream *headers*, which usually follow the whole request body.
  Slow uploads need a route with a longer timeout, or they end in 408.
- Without a `circuit_breaker`, `least_connections` and `round_robin` do not react to an upstream
  that fails quickly while its health check passes; fast failures even keep its in-flight count low.
- The breaker cannot tell a broken server from a request that breaks a server. If some request
  reliably gets a 5xx, a client that keeps sending it can open the circuits of the whole pool when
  there is little other traffic. Retries speed this up, as each of these requests fails on two
  upstreams. Give such endpoints a pool of their own, with `max_retries = 0`.
- Requests with a body are not retried, not even if the connection was refused and nothing was sent.
- A DNS name counts as one upstream, however many addresses it resolves to.
- HTTP/2 upstreams receive the upstream address as `:authority`; the original host is in
  `X-Forwarded-Host`. HTTP/1.1 upstreams receive the original `Host`.
- `X-Forwarded-Proto` is always `http`, even if something in front of ballast terminated TLS.
- An upstream that is not up yet when ballast starts fails its first probe and is out until
  `healthy_threshold` probes have passed. Start upstreams first, or expect a few seconds of 503s.
- Reported latency leaves out ballast's own overhead. `benches/run.sh` measures it from outside.
- Requests are counted when headers are ready. A response that breaks off mid-body still counts under
  its status.
- The admin listener has no authentication or TLS.
- Rate limits are per process. Several ballast instances each grant the full rate.
- The breaker judges response headers. An upstream that sends `200` and then dies mid-body does not
  trip it.
