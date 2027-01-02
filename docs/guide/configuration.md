# Configuration

ballast reads one [TOML](https://toml.io) file. Pass its path with `--config`, or name it
`ballast.toml` and start ballast in the same directory.

This is a complete configuration:

```toml
[server]
listen = "0.0.0.0:8080"

[[pools]]
name = "app"
balancer = "ewma"
upstreams = ["10.0.0.11:3000", "10.0.0.12:3000"]

[[routes]]
path_prefix = "/"
pool = "app"
```

It has the three parts that every configuration needs: an address to listen on, at least one *pool* of
interchangeable upstreams, and at least one *route* that sends requests to a pool.

All durations are whole milliseconds. ballast rejects settings it does not know, so a typo stops it
from starting instead of being ignored. To check a file without starting anything:

```bash
ballast --check --config ballast.toml
```

The repository's [`ballast.toml`](https://github.com/R-zin/Ballast/blob/main/ballast.toml) shows every
setting in context.

## Changing a running ballast

ballast looks at the file every two seconds, and applies changes to **pools, routes and rate limits**
without dropping a request. To apply them at once, send `SIGHUP`:

```bash
kill -HUP "$(pidof ballast)"
```

If the new file has a mistake, ballast logs the reason and keeps running with the old one.

The other sections, `[server]`, `[admin]`, `[reload]` and `[limits]`, need a restart. ballast logs a
warning when you change them.

## Server

```toml
[server]
listen = "0.0.0.0:8080"
header_read_timeout_ms = 10_000
drain_timeout_ms = 15_000
```

| Setting | Default | Meaning |
|:--|--:|:--|
| `listen` | required | IP address and port for client traffic. It accepts HTTP/1.1, and HTTP/2 without TLS. |
| `header_read_timeout_ms` | 10,000 | Closes connections that take longer than this to send a request's headers. Also closes HTTP/1.1 connections that have been idle this long. |
| `drain_timeout_ms` | 15,000 | How long requests may take to finish after ballast is told to stop. |

## Admin port

```toml
[admin]
listen = "127.0.0.1:9090"
```

| Setting | Default | Meaning |
|:--|--:|:--|
| `listen` | required | IP address and port for the dashboard and metrics. |

Leave the section out to turn the admin port off. It is read-only but has no password, so keep it on
loopback or a private network. [Monitoring](monitoring.md) describes what it serves.

## Reload

```toml
[reload]
watch_interval_ms = 2_000
```

| Setting | Default | Meaning |
|:--|--:|:--|
| `watch_interval_ms` | 2,000 | How often to look for changes to the file. With 0, only `SIGHUP` applies them. |

A change takes effect once two looks in a row find the same content, so that a half-written file is
never used.

## Limits

These keep memory bounded. Each is a ceiling for the whole process.

```toml
[limits]
max_connections = 10_000
max_in_flight_requests = 4_096
max_buffer_bytes = 65_536
h2_max_concurrent_streams = 128
h2_connection_window_bytes = 262_144
```

| Setting | Default | Meaning, and what happens beyond it |
|:--|--:|:--|
| `max_connections` | 10,000 | Client connections. More have to wait in the operating system's queue. |
| `max_in_flight_requests` | 4,096 | Requests in progress. More get a 503 at once. |
| `max_buffer_bytes` | 65,536 | Bytes held per connection (HTTP/1.1) or stream (HTTP/2), in each direction. Reading pauses until some have been passed on. |
| `h2_max_concurrent_streams` | 128 | Requests at a time on one HTTP/2 connection. The client has to wait. |
| `h2_connection_window_bytes` | 262,144 | Bytes in transit on one HTTP/2 connection, over all of its streams. |

The two sizes in bytes must be at least 8,192.

A request uses up to four buffers, so the most memory that requests can take is about
`max_in_flight_requests × 4 × max_buffer_bytes`: 1 GiB with the defaults. Real use is far lower,
because buffers only fill up when someone reads slowly. On a small machine, lower
`max_in_flight_requests` first.

Raise `max_buffer_bytes` if you move large files over long distances with HTTP/2. A single stream can
send one buffer per round trip, which at 50 ms comes to about 1.3 MB per second.

## Rate limit

Limits each client to a steady rate, with room for short bursts. Leave the section out if you do not
want one.

```toml
[rate_limit]
enabled = true
requests_per_second = 100
burst = 200
max_tracked_clients = 65_536
idle_ttl_ms = 60_000
```

All five are required.

| Setting | Meaning |
|:--|:--|
| `enabled` | `false` turns the limit off but keeps the settings. |
| `requests_per_second` | The rate a client can keep up indefinitely. |
| `burst` | How many requests a client that has been quiet may send at once. |
| `max_tracked_clients` | How many clients to remember, at least 1,024. When the table is full, new clients share an allowance. |
| `idle_ttl_ms` | When to forget a quiet client. Must be at least `burst / requests_per_second`, as a duration. |

A client over its limit gets a 429 with a `Retry-After` header.

An IPv4 client is one address. An IPv6 client is a /64 network, since a single device can use
billions of addresses in it.

> **Behind another proxy, leave this off.** ballast sees only the address that connects to it. All of
> your users would share one allowance.

## Pools

```toml
[[pools]]
name = "api"
balancer = "ewma"
ewma_decay_ms = 10_000
protocol = "http1"
connect_timeout_ms = 1_000
response_timeout_ms = 5_000
max_retries = 1
max_idle_connections = 128
upstreams = ["10.0.0.11:3000", "10.0.0.12:3000", "api-3.internal:3000"]
```

| Setting | Default | Meaning |
|:--|--:|:--|
| `name` | required | What routes and metrics call this pool. |
| `upstreams` | required | Servers, as `host:port`. All of them must be able to answer every request sent to the pool. |
| `balancer` | `round_robin` | How to choose among them. See below. |
| `ewma_decay_ms` | 10,000 | Only for `ewma`: roughly how long a measurement counts. Lower reacts faster, but also to noise. |
| `protocol` | `http1` | What the upstreams speak: `http1`, or `http2` without TLS. |
| `connect_timeout_ms` | 1,000 | How long connecting to an upstream may take. Then the client gets a 502. |
| `response_timeout_ms` | 5,000 | How long an upstream may take to begin its response, counted from the start of the request. Then the client gets a 504. |
| `max_retries` | 1 | On how many other upstreams to try a request that failed. 0 turns this off. See [below](#retries). |
| `max_idle_connections` | 128 | Unused connections to keep open per upstream. |

### Choosing a balancer

| `balancer` | Sends the next request to | Choose it when |
|:--|:--|:--|
| `ewma` | the upstream with the lowest latency × requests in progress | upstreams differ in speed, or can slow down. A good choice for most services. |
| `least_connections` | the upstream with the fewest requests in progress | requests differ a lot in how long they take. |
| `round_robin` | each upstream in turn | upstreams and requests are all alike, or you want the simplest behaviour. |

With `ewma`, upstreams within 25% of the best count as equally good and take turns. A failure counts
as a very slow response, so even an upstream that fails instantly is avoided.

Only `ewma` reacts to failures by itself. With the other two, add a circuit breaker.

### Retries

If an upstream answers with a 5xx status, takes too long, or cannot be reached, ballast sends the
request to another one. The client notices at most that it took longer.

This happens only when sending a request twice does no harm: its method is `GET`, `HEAD`, `OPTIONS`,
`TRACE`, `PUT` or `DELETE`, and it has no body. A `POST` is never repeated, since it might create a
second order.

Each try gets the full `response_timeout_ms`. With the settings above, a client can wait up to ten
seconds before it gets a 504.

> **Set `max_retries = 0`** if your service does not keep to these rules, for example if a `GET` changes
> something.

## Health checks

```toml
[[pools]]
name = "api"
upstreams = ["10.0.0.11:3000", "10.0.0.12:3000"]

[pools.health_check]
path = "/health"
interval_ms = 2_000
timeout_ms = 500
healthy_threshold = 2
unhealthy_threshold = 3
```

ballast requests `path` from every upstream at regular intervals, and stops using those that do not
answer with a 2xx status. If you add the section, all five settings are required.

| Setting | Meaning |
|:--|:--|
| `path` | What to request. Choose a page that is quick and works only if the service does. |
| `interval_ms` | Time between checks. |
| `timeout_ms` | How long an answer may take. |
| `healthy_threshold` | Checks that must pass in a row before an upstream is used again. |
| `unhealthy_threshold` | Checks that must fail in a row before an upstream is taken out. |

The first check after a start decides by itself. If you start ballast before your upstreams, clients
get a 503 until enough checks have passed.

## Circuit breaker

A health check notices that a server is gone. It does not notice a server whose health page works
while everything else fails. The circuit breaker does, because it watches real requests.

```toml
[[pools]]
name = "api"
upstreams = ["10.0.0.11:3000", "10.0.0.12:3000"]

[pools.circuit_breaker]
failure_threshold = 5
open_ms = 10_000
half_open_probes = 2
```

If you add the section, all three settings are required.

| Setting | Meaning |
|:--|:--|
| `failure_threshold` | Failures in a row that open the circuit. While it is open, the upstream gets no requests. |
| `open_ms` | How long it stays open. After that, ballast tries a few real requests. |
| `half_open_probes` | How many of those must succeed to close the circuit. One failure opens it again. |

A failure is a 5xx status, a timeout, or a connection that cannot be made or breaks. A success resets
the count. Slow or disconnecting clients count as neither.

> **One bad request can look like a bad server.** If some request always causes a 500, a client that
> repeats it can open the circuits of a whole pool that has little other traffic. Give such an
> endpoint a pool of its own.

## Routes

```toml
[[routes]]
path_prefix = "/reports"
pool = "api"
response_timeout_ms = 30_000

[[routes]]
path_prefix = "/"
pool = "api"
```

| Setting | Default | Meaning |
|:--|--:|:--|
| `path_prefix` | required | Requests whose path starts with this. Begins with `/`, and does not end with one unless it is just `/`. |
| `pool` | required | The pool to send them to. |
| `response_timeout_ms` | the pool's | Replaces the pool's timeout for this route. |

The longest matching prefix wins, and the order in the file does not matter. Prefixes match whole
segments: `/static` matches `/static` and `/static/logo.svg`, but not `/staticky`. The path reaches the
upstream unchanged.

Without a route for `/`, paths that nothing matches get a 404.

Give slow endpoints and large uploads a route with a longer timeout. The timeout runs until the
response begins, which is usually after the whole upload.

## What upstreams receive

Requests are passed on as they came, except for these headers:

| Header | Value |
|:--|:--|
| `X-Forwarded-For` | The client's address, added to the end if the header was already there. |
| `X-Forwarded-Host` | The host that the client asked for. |
| `X-Forwarded-Proto` | Always `http`. |
| `Host` | Unchanged for HTTP/1.1 upstreams. HTTP/2 upstreams get their own address. |

Headers that only concern one connection, such as `Connection` and `Upgrade`, are not passed on.
