# Benchmarks

## Compared with other proxies

Six proxies, one CPU core each, with the same upstreams and the same load:

| | Requests/s, one core | CPU per request | Memory | p99, all healthy | p99, one slow | p99, one failing | p99, one hanging |
|:--|--:|--:|--:|--:|--:|--:|--:|
| HAProxy | 56,800 | 18 µs | 15 MiB | 7.6 ms | 107 ms | 7.6 ms | 7.6 ms |
| nginx | 48,600 | 20 µs | 12 MiB | 7.6 ms | 107 ms | 7.5 ms | 7.5 ms |
| **ballast** | 46,900 | 21 µs | 12 MiB | 7.5 ms | 10.2 ms | 7.7 ms | 7.6 ms |
| Envoy | 20,000 | 50 µs | 73 MiB | 8.3 ms | 107 ms | 8.9 ms | 506 ms |
| Traefik | 11,700 | 85 µs | 155 MiB | 17.1 ms | 21.8 ms | 17.3 ms | 21.7 ms |
| Caddy | 10,400 | 96 µs | 68 MiB | 14.6 ms | 108 ms | 14.9 ms | 16.1 ms |

- **HAProxy and nginx serve more requests per core.** ballast comes close to nginx, and serves more than
  twice as many as Envoy.
- **When one upstream takes 100 ms instead of 5, ballast has the lowest p99.** Here nginx, HAProxy,
  Envoy and Caddy send each request to the upstream with the fewest open ones, so the slow one keeps
  getting a share. ballast and Traefik also look at how long each upstream takes.
- **Errors and hangs rarely reach clients through any of them.** All six try a failed request again on
  another upstream. At most 3 requests in 30,000 failed. A hang can still cost a client the full timeout
  of 500 ms: with Envoy 1% of requests waited that long, and with HAProxy, Traefik and Caddy 0.1%.

How it was measured:

- On 2 January 2027, on a cloud VM with 4 vCPUs (Intel Xeon at 2.1 GHz): one for the proxy, one for the
  upstreams, and two for the load generator, [oha](https://github.com/hatoo/oha).
- With tiny responses over plain HTTP/1.1. Larger responses, TLS and HTTP/2 were not compared.
- The first three columns are at full load, with 128 connections. The p99 is at 5,000 requests per
  second with healthy upstreams and at 3,000 in the other tests, where the trouble lasts six of ten
  seconds.
- Each number is the median of three rounds.
- nginx 1.31.11, HAProxy 3.5.0, Envoy 1.40.2, Traefik 3.8.3 and Caddy 2.11.9. Retrying errors slows
  some of them down, so that was switched on only in the tests with trouble. In ballast it was always on.
- The configurations are ours. Someone who knows the other proxies better may get more out of them.

The [configurations](https://github.com/R-zin/Ballast/tree/main/benches/compare) and
[every measurement](https://github.com/R-zin/Ballast/blob/main/benches/compare/results.json) are in the
repository. To repeat the comparison on Linux, install the proxies and oha, then:

```bash
python3 benches/compare/run.py
```

It takes about 20 minutes. Proxies that are not installed are left out.

## What ballast adds, and what a failure costs

Two [k6](https://grafana.com/docs/k6/latest/set-up/install-k6/) scripts measure ballast alone, each to
answer one question:

| Script | Question |
|:--|:--|
| `baseline.js` | What does ballast cost? The same load goes straight to the upstreams, then through ballast. |
| `spike_failover.js` | What do clients notice when traffic jumps tenfold while one upstream returns errors and then another hangs? |

At 5,000 requests per second, against three upstreams that take 5 ms to respond:

| Measurement | Result |
|:--|--:|
| Latency added by ballast, median | 0.27 ms |
| p99 through ballast | 7.7 ms |
| p99 straight to the upstreams | 7.5 ms |
| Errors while two of three upstreams fail in turn | 0 of 96,990 |
| p99 during those failures and the spike | 7.9 ms |
| CPU time per request | 58 µs |
| Peak memory | 16 MiB |

These come from a cloud VM with 4 vCPUs (Intel Xeon at 2.1 GHz). ballast, k6 and the upstreams shared
those cores, and k6 ran out of CPU first. So this is not the most that ballast can handle. At full load
a request costs less CPU time than here, because more of them share each system call.

The [launch site](https://github.com/R-zin/Ballast/tree/main/site) replays a different run of the same
test, which is why its numbers differ slightly.

### Run them yourself

Install k6. Then, in the repository:

```bash
benches/run.sh
```

It builds ballast, starts three simulated upstreams, runs both scripts, and prints a table. To use the
rates from the table above:

```bash
RATE=5000 PEAK=5000 benches/run.sh
```

To run one script only:

```bash
benches/run.sh --only spike_failover
```

### Compare two versions

Measure before your change:

```bash
benches/run.sh --out /tmp/before
```

And again after it:

```bash
benches/run.sh --out /tmp/after --base /tmp/before
```

The second run fails if p99 or the error rate got worse by more than normal noise. CI does the same
for every pull request.

### Why a fixed arrival rate

Both scripts send requests at a fixed rate, whether or not earlier ones have been answered. The more
common way is a fixed number of clients that each wait for a response before they ask again. That
hides problems: a server that stalls receives fewer requests exactly while it is stalling, so few of
them count as slow.
