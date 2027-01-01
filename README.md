# ballast

[![CI](https://github.com/R-zin/Ballast/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/R-zin/Ballast/actions/workflows/ci.yml)

An adaptive HTTP/1.1 and HTTP/2 reverse proxy and load balancer in Rust. It sends each request to the
upstream that is answering fastest, takes failing ones out within a few requests, and stays within
fixed memory limits however much traffic arrives.

- **Balancing:** latency-aware (EWMA latency × requests in flight), least connections, or round robin.
- **Failure handling:** active health checks, plus a circuit breaker per upstream that also catches
  servers whose health check still passes.
- **Overload protection:** per-client rate limits, and caps on connections, requests and buffers.
  Excess requests get an immediate 429 or 503 instead of a place in a growing queue.
- **Operations:** configuration reload without dropping requests, graceful shutdown, Prometheus
  metrics, and a live dashboard inside the binary.
- **Code:** no `unsafe`, and no `unwrap` or `expect` outside tests. The compiler enforces both.

## Results

At 5,000 requests per second, against three upstreams that take 5 ms to respond:

| | 4-vCPU cloud VM | Your machine |
|:--|--:|--:|
| Latency added by ballast, median | 0.22 ms | _fill in_ |
| p99 through ballast (straight to the upstreams) | 10.1 ms (8.3 ms) | _fill in_ |
| Errors while two of three upstreams fail in turn | 0.046% | _fill in_ |
| p99 during those failures and a tenfold traffic spike | 8.8 ms | _fill in_ |
| CPU time per request | 83 µs | _fill in_ |
| Peak memory | 17 MiB | _fill in_ |

Measured with k6 2.4.0 on an Intel Xeon at 2.1 GHz. The load generator, ballast and the upstreams
shared the four cores, so this is not a maximum: k6 ran out of CPU before ballast did. To fill in the
last column, run `RATE=5000 PEAK=5000 benches/run.sh`.

## Architecture

```mermaid
flowchart TB
    clients([Clients]) -->|HTTP/1.1 or h2c| admit

    subgraph ballast
        admit["<b>Admit</b><br/>connection cap, request cap, rate limit"]
        admit --> route["<b>Route</b><br/>longest path prefix"]
        route --> pick["<b>Pick an upstream</b><br/>EWMA, least connections or round robin"]
        pick --> forward["<b>Stream both ways</b><br/>bounded buffers, timeouts"]

        snapshot[("Routes and pools<br/>immutable snapshot")] -.-> route
        reload["Config reload"] -.->|swaps pointer| snapshot
        state[("Per-upstream atomics<br/>latency, in flight,<br/>health, circuit")] -.-> pick
        forward -.->|outcome, latency| state
        health["Health checks"] -.-> state
        state -.-> admin["<b>Admin port</b><br/>dashboard, metrics"]
    end

    forward --> upstreams([Upstreams])
    admin --> operator([You, Prometheus])
```

Requests read their routes from an immutable snapshot, so a reload never blocks them and never
changes the rules for one halfway through. Everything that changes per request is an atomic belonging
to one upstream. [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) explains the reasoning, the memory
bounds and the known limitations.

## Quickstart

You need Rust 1.88 or newer. Start five fake upstreams, which match the sample configuration:

```bash
cargo run --release --example mock_upstream
```

In a second terminal, start ballast:

```bash
cargo run --release -- --config ballast.toml
```

In a third, send some traffic, and watch it at <http://127.0.0.1:9090/>:

```bash
for i in $(seq 60); do curl -sZ --parallel-max 20 -o /dev/null "localhost:8080/?[1-80]"; sleep 1; done
```

While that runs, break an upstream. Its health check keeps passing, but its share of the traffic drops
to almost nothing after a few failures, and the fifth in a row opens its circuit:

```bash
curl -X POST localhost:9003/_mock/error
```

`hang` and `down` simulate other failures, and `ok` repairs it.

The [guide](https://r-zin.github.io/Ballast/) explains every setting, and how to run and monitor
ballast in production. [ballast.toml](ballast.toml) shows all settings in one file. ballast applies changes to the file within two seconds, or at once on `SIGHUP`.

The admin port is read-only but has no password. Keep it on loopback or a private network.

## Benchmarks

Install [k6](https://grafana.com/docs/k6/latest/set-up/install-k6/), then:

```bash
benches/run.sh
```

| Script | Question it answers |
|:--|:--|
| [`baseline.js`](benches/baseline.js) | What does ballast cost? The same load goes straight to the upstreams, then through ballast. |
| [`spike_failover.js`](benches/spike_failover.js) | What do clients notice when traffic jumps tenfold while one upstream returns errors and then another hangs? |

Requests arrive at a fixed rate, whether or not earlier ones have been answered. If clients waited
instead, a stalled server would receive fewer requests exactly while it is slow, and the percentiles
would hide the stall.

To see whether a change made things worse, keep the results from before and compare:

```bash
benches/run.sh --out /tmp/before
```

```bash
benches/run.sh --out /tmp/after --base /tmp/before
```

CI does this for every pull request, with both versions on the same machine. It fails if p99 or the
error rate got worse by more than normal noise, and puts the table in the job summary.

## Profiling

[cargo-flamegraph](https://github.com/flamegraph-rs/flamegraph) shows where CPU time goes. It needs
`perf` on Linux (`linux-tools-generic` on Ubuntu) and Xcode on macOS.

```bash
cargo install flamegraph
```

Start the upstreams, then ballast under the profiler. The `profiling` profile is the release build
plus debug symbols:

```bash
cargo run --release --example mock_upstream -- 19001 19002 19003
```

```bash
cargo flamegraph --profile profiling -- --config benches/ballast.toml
```

Put it under load from a third terminal. Then press Ctrl-C in the second, and open `flamegraph.svg`
in a browser:

```bash
RATE=5000 k6 run benches/baseline.js
```

If `perf` is not permitted to record, run `sudo sysctl kernel.perf_event_paranoid=1` first. The
recording, `perf.data`, can take hundreds of megabytes and is safe to delete.

On the machine above, choosing a route and an upstream took 1.3% of CPU time, rewriting headers 3%,
and recording the outcome 1.5%. Nearly all the rest was hyper, tokio and the kernel's network stack.

## Development

```bash
cargo test
```

```bash
cargo clippy --all-targets -- -D warnings
```

The integration tests run the real proxy against in-process upstreams, and need nothing else
installed.

### Guide and launch page

The guide in `docs/` is built with [mdBook](https://rust-lang.github.io/mdBook/), and published to
GitHub Pages from `main`. To preview it:

```bash
mdbook serve docs
```

The launch page in `site/` is plain HTML, CSS and JavaScript without a build step. Any static host can
serve it. On Vercel, set the root directory to `site`. To preview it:

```bash
python3 -m http.server --directory site 8000
```
