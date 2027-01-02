# Monitoring

The admin port serves the same numbers in three forms:

| Path | For |
|:--|:--|
| `/` | You: a live dashboard. It works without internet access. |
| `/metrics` | Prometheus |
| `/api/stats` | Scripts: JSON, updated once a second |

## The dashboard

Open the admin address in a browser, for example <http://127.0.0.1:9090/>. If ballast runs on a server
and the admin port listens on loopback, as it should, forward the port first:

```bash
ssh -L 9090:127.0.0.1:9090 your-server
```

At the top are the totals over the last ten seconds, then two minutes of history, and then a card for
each upstream. When one is out, its card says why: a failing health check, or an open circuit.

## Prometheus

```yaml
scrape_configs:
  - job_name: ballast
    static_configs:
      - targets: ["127.0.0.1:9090"]
```

Prometheus itself uses port 9090 by default. If both run on one machine, give one of them another port.

### Useful queries

Requests per second:

```text
sum(rate(ballast_requests_total[1m]))
```

Share of requests that failed:

```text
sum(rate(ballast_requests_total{status="5xx"}[5m])) / sum(rate(ballast_requests_total[5m]))
```

99th percentile latency:

```text
histogram_quantile(0.99, sum by (le) (rate(ballast_request_duration_seconds_bucket[5m])))
```

Share of traffic that each upstream gets:

```text
sum by (upstream) (rate(ballast_upstream_request_duration_seconds_count[1m]))
  / ignoring(upstream) group_left sum(rate(ballast_upstream_request_duration_seconds_count[1m]))
```

### Alerts

```yaml
groups:
  - name: ballast
    rules:
      - alert: UpstreamOut
        expr: ballast_upstream_healthy == 0 or ballast_upstream_circuit_state{state="open"} == 1
        for: 1m
        annotations:
          summary: "{{ $labels.upstream }} in pool {{ $labels.pool }} gets no traffic"
      - alert: ClientsSeeErrors
        expr: |
          sum(rate(ballast_requests_total{status="5xx"}[5m]))
            / sum(rate(ballast_requests_total[5m])) > 0.01
        for: 5m
        annotations:
          summary: "More than 1% of requests fail"
      - alert: Overloaded
        expr: rate(ballast_proxy_errors_total{reason="overloaded"}[1m]) > 0
        annotations:
          summary: "ballast refuses requests because max_in_flight_requests is reached"
```

A broken upstream does not have to mean that clients see errors. The first alert can wait until
morning; the second cannot.

## Metric reference

| Metric | Type | Meaning |
|:--|:--|:--|
| `ballast_requests_total` | counter | Finished requests by `status`: `2xx`, `3xx`, `4xx`, `5xx`, `other`, or `aborted` if the client left before the response. |
| `ballast_proxy_errors_total` | counter | Responses that ballast wrote itself, by [`reason`](troubleshooting.md#what-each-error-means). |
| `ballast_retries_total` | counter | Requests sent to another upstream because the one before had failed. |
| `ballast_requests_in_flight` | gauge | Requests in progress. |
| `ballast_active_connections` | gauge | Open client connections. |
| `ballast_connections_total` | counter | Client connections accepted. |
| `ballast_rate_limit_tracked_clients` | gauge | Clients in the rate limiter's table. |
| `ballast_request_duration_seconds` | histogram | Time from the end of the request to the start of the upstream's response, or to its failure. |
| `ballast_requests_per_second` | gauge | Average over the last 10 seconds. |
| `ballast_request_duration_quantiles_seconds` | summary | Median, 95th and 99th percentile over the last 10 seconds. |

These have the labels `pool` and `upstream`:

| Metric | Type | Meaning |
|:--|:--|:--|
| `ballast_upstream_healthy` | gauge | 0 while health checks fail, otherwise 1. |
| `ballast_upstream_circuit_state` | gauge | 1 for the current `state`, which is `closed`, `open` or `half_open`, and 0 for the others. |
| `ballast_upstream_circuit_opened_total` | counter | How often the circuit opened. |
| `ballast_upstream_failures_total` | counter | Requests that ended in a 5xx, a timeout or a broken connection, including those that were then retried elsewhere. |
| `ballast_upstream_requests_in_flight` | gauge | Requests in progress at this upstream. |
| `ballast_upstream_request_duration_seconds` | histogram | Like the total above, for this upstream. |

With more than one ballast, calculate rates and percentiles from the counters and histograms, as in
the queries above. Averages of percentiles mean nothing.

## Logs

ballast logs to standard error. It reports changes, such as an upstream that became unhealthy or a
circuit that opened, and every request that an upstream did not answer. Successful requests are not
logged. To see refused requests as well, such as those over the rate limit:

```bash
RUST_LOG=ballast=debug ballast --config ballast.toml
```
