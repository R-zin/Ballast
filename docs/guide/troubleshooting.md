# Troubleshooting

## Was it ballast or the upstream?

When ballast answers a request itself, the body is a short plain-text line such as
`no upstream available`. Anything else came from an upstream.

To see totals, look at the metric `ballast_proxy_errors_total`. For single requests, look at the log:
failures of an upstream are always there, and refused requests are there after you start ballast with
`RUST_LOG=ballast=debug`.

## What each error means

| Status | `reason` | What happened | What to do |
|--:|:--|:--|:--|
| 400 | `client_aborted` | The client's upload broke off. | Usually nothing. |
| 404 | `no_route` | No route matches the path. | Add a route. `/` matches everything. |
| 408 | `client_timeout` | The client was still uploading when the response timeout ran out. | Give uploads a route with a longer `response_timeout_ms`. |
| 429 | `rate_limited` | The client is over its rate limit. | See [below](#one-client-gets-429). |
| 501 | `unsupported` | A `CONNECT` request, or another kind that a reverse proxy cannot serve. | Do not use ballast as a forward proxy. |
| 502 | `connect_failed` | ballast could not connect to the upstream. | Check that it runs, and its address and firewall. |
| 502 | `upstream_failed` | The connection broke before the response began. | Look for crashes in the upstream's log. |
| 502 | `bad_response` | The upstream tried to switch protocols. | WebSocket is not supported. |
| 503 | `overloaded` | `max_in_flight_requests` was reached. | See [below](#503-overloaded). |
| 503 | `no_upstream` | Every upstream in the pool is out. | See [below](#503-no-upstream-available). |
| 504 | `upstream_timeout` | The upstream took longer than `response_timeout_ms` to begin its response. | Find out why it is slow, or give that route more time. |

Responses with 429 and 503 have a `Retry-After` header that says how many seconds to wait.

## 503: no upstream available

Every upstream in the pool has a failing health check or an open circuit. The dashboard shows which.

- **Just after a start:** upstreams that were not ready for their first health check are out until
  `healthy_threshold` checks have passed.
- **All health checks fail:** request the health page yourself, from the machine that ballast runs on.
  It must answer with a 2xx status. A redirect counts as a failure.
- **All circuits are open:** the upstreams answer their health checks but fail real requests. Often
  they share a broken dependency, such as a database.

## 503: overloaded

More requests are in progress than `max_in_flight_requests` allows. Raising the limit helps only if the
upstreams can do more work. Compare `ballast_request_duration_seconds` with its usual values first: if
upstreams became slower, requests pile up even though no more arrive.

## One client gets 429

- **It is a load test.** A load generator is one client. Set `enabled = false` in `[rate_limit]`.
- **Another proxy is in front.** All users then share one address, and so one allowance. Turn the
  limit off and use the one in the outer proxy.
- **Many users share an address,** for example in an office. Raise `burst` before you raise
  `requests_per_second`.

## An upstream gets little traffic

With `ewma`, that is what should happen to one that is slower than the others or has just failed. Its
card on the dashboard shows its latency. It gets its share back gradually after it recovers, or at once
if its circuit had opened.

## A configuration change does nothing

Look at the log:

- `reload failed, keeping the current config` comes with the reason. Fix it and save again.
- `changes to these sections need a restart` means that you changed `[server]`, `[admin]`, `[reload]`
  or `[limits]`.
- If there is nothing at all, check that you edited the file that `--config` names.

## ballast does not start

It prints the reason. The most common ones:

| Message | Cause |
|:--|:--|
| `unknown field` | A typo, or a setting in the wrong section. |
| `invalid uri character` | An upstream is written as a URL. Leave out `http://`. |
| `must be host:port` | An upstream has no port. |
| `uses unknown pool` | A route names a pool that does not exist. |
| `Address already in use` | Something else listens on that port. |

## Connections are refused or time out at high load

ballast accepts at most `max_connections`. More wait in the operating system's queue, whose length on
Linux is limited by `net.core.somaxconn`.

If the log says `accept failed` with `Too many open files`, raise the
[limit on open files](production.md#open-files).

## Something else

Open an [issue](https://github.com/R-zin/Ballast/issues) with your configuration, the log, and the
output of `ballast --version`.
