# Benchmarks

Two [k6](https://grafana.com/docs/k6/latest/set-up/install-k6/) scripts measure ballast, each to
answer one question:

| Script | Question |
|:--|:--|
| `baseline.js` | What does ballast cost? The same load goes straight to the upstreams, then through ballast. |
| `spike_failover.js` | What do clients notice when traffic jumps tenfold while one upstream returns errors and then another hangs? |

## Results

At 5,000 requests per second, against three upstreams that take 5 ms to respond:

| Measurement | Result |
|:--|--:|
| Latency added by ballast, median | 0.22 ms |
| p99 through ballast | 10.1 ms |
| p99 straight to the upstreams | 8.3 ms |
| Errors while two of three upstreams fail in turn | 0.046% |
| p99 during those failures and the spike | 8.8 ms |
| CPU time per request | 83 µs |
| Peak memory | 17 MiB |

These come from a cloud VM with 4 vCPUs (Intel Xeon at 2.1 GHz). ballast, k6 and the upstreams shared
those cores, and k6 ran out of CPU first. So this is not the most that ballast can handle.

The [launch site](https://github.com/R-zin/Ballast/tree/main/site) replays a different run of the same
test, which is why its numbers differ slightly.

## Run them yourself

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

## Compare two versions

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

## Why a fixed arrival rate

Both scripts send requests at a fixed rate, whether or not earlier ones have been answered. The more
common way is a fixed number of clients that each wait for a response before they ask again. That
hides problems: a server that stalls receives fewer requests exactly while it is stalling, so few of
them count as slow.
