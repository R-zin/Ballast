# Running in production

## Install

Build ballast on a machine with the same operating system and processor type as your server:

```bash
cargo build --release --locked
```

The result is a single file, `target/release/ballast`. Copy it to the server, for example to
`/usr/local/bin/ballast`, and put your configuration in `/etc/ballast/ballast.toml`.

## Run it with systemd

Save this as `/etc/systemd/system/ballast.service`:

```ini
[Unit]
Description=ballast load balancer
Wants=network-online.target
After=network-online.target

[Service]
ExecStartPre=/usr/local/bin/ballast --check --config /etc/ballast/ballast.toml
ExecStart=/usr/local/bin/ballast --config /etc/ballast/ballast.toml
ExecReload=/bin/kill -HUP $MAINPID
Restart=on-failure
# Longer than drain_timeout_ms, so that requests can finish.
TimeoutStopSec=20
LimitNOFILE=65536

DynamicUser=yes
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes

[Install]
WantedBy=multi-user.target
```

Then start it, now and at every boot:

```bash
sudo systemctl enable --now ballast
```

To listen on a port below 1024, add `AmbientCapabilities=CAP_NET_BIND_SERVICE` to the `[Service]` part.

### Open files

Every connection uses a file descriptor. ballast needs one for each client connection, one for each
request in progress to an upstream, and one for each idle upstream connection. With the default limits
and ten upstreams, that is about 10,000 + 4,096 + 1,280. Many systems allow only 1,024 per process,
which is why the service file raises the limit.

## HTTPS

ballast does not speak TLS. Put something in front of it that does, on the same machine or a network
you trust. With [Caddy](https://caddyserver.com), which also obtains the certificate, this is all it takes:

```text
www.example.com {
    reverse_proxy 127.0.0.1:8080
}
```

In that setup:

- **Turn ballast's rate limit off.** It would see all clients as one address. Limit rates in the
  terminator instead.
- **Make ballast listen on `127.0.0.1`,** so that nobody can go around the terminator.
- **Do not rely on `X-Forwarded-Proto`.** ballast sets it to `http`, even if the client used HTTPS.

## Stopping and upgrading

`SIGTERM` or Ctrl-C makes ballast stop in order. It refuses new connections, lets requests finish for
up to `drain_timeout_ms`, and exits. A second signal ends it at once.

New connections are refused until the new process listens. To upgrade without that gap, run two
ballast instances behind a DNS name or another balancer, and restart one at a time.

## Adding and removing upstreams

Edit the list and save the file. ballast applies it within a few seconds:

- **A new upstream** begins with an average share of the traffic. If its first health check fails, it is
  taken out until enough have passed.
- **A removed upstream** gets no new requests. Those in progress finish normally.
- **All others** keep their history, so nothing is forgotten about a slow or broken one.

To take a server down, remove it here first. When its card has disappeared from the dashboard, wait as
long as your slowest request takes, and then stop it.

## Before you go live

- [ ] `ballast --check` accepts the configuration.
- [ ] Every pool has a health check and a circuit breaker.
- [ ] `response_timeout_ms` is longer than your slowest normal response. Slow endpoints have their own
      route.
- [ ] The admin port cannot be reached from outside.
- [ ] The rate limit is on if clients connect directly, and off if another proxy is in front.
- [ ] The process may open enough files.
- [ ] Prometheus reads the metrics, and you get an [alert](monitoring.md#alerts) when a circuit opens.
