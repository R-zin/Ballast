# Getting started

In this chapter you run ballast on your own machine, in front of five simulated servers. Then you
break one of them, and watch the traffic move.

## What you need

- [Rust](https://rustup.rs) 1.88 or newer
- Git and curl
- Four terminals

There are no ready-made binaries yet, so the first start takes a minute or two to compile.

## Start the upstreams

```bash
git clone https://github.com/R-zin/Ballast
```

```bash
cd Ballast
```

```bash
cargo run --release --example mock_upstream
```

This starts five small servers. They match the pools in `ballast.toml`: ports 9001 to 9003 form the
pool `api`, and 9101 and 9102 the pool `static`. Leave it running.

## Start ballast

In a second terminal, in the same directory:

```bash
cargo run --release -- --config ballast.toml
```

It listens on port 8080. In a third terminal, send it a request:

```bash
curl localhost:8080/hello
```

```text
hello from 9001
```

Repeat the command, and other servers answer too. Paths under `/static` go to the other pool:

```bash
curl localhost:8080/static/logo.svg
```

```text
hello from 9101
```

## Break a server

Open the dashboard at <http://127.0.0.1:9090/>. Then send a minute of traffic from the third terminal,
80 requests each second:

```bash
for i in $(seq 60); do curl -sZ --parallel-max 20 -o /dev/null "localhost:8080/?[1-80]"; sleep 1; done
```

In the pool `api`, each card shows about a third of the traffic. Now, from a fourth terminal, make one
server answer every request with an error:

```bash
curl -X POST localhost:9003/_mock/error
```

Two things happen to 9003, one after the other:

1. **Its share of the traffic drops to almost nothing at once.** A failure counts as a very slow
   response, so the balancer prefers the other two. When we tried this, four requests failed.
2. **About 15 seconds later, its card says "Down: circuit open".** Now and then ballast still tried
   the server, and the fifth failure in a row opened its circuit.

Its health check passes the whole time, so health checks alone would have noticed nothing.

## Repair it

```bash
curl -X POST localhost:9003/_mock/ok
```

Within ten seconds ballast sends the server two test requests. Both succeed, the circuit closes, and
9003 gets its share again.

The simulated servers have two more ways to fail. `hang` makes one stop answering, and `down` makes it
refuse connections:

```bash
curl -X POST localhost:9003/_mock/hang
```

## Change the configuration while it runs

Open `ballast.toml` in an editor. In the pool `api`, replace `balancer = "ewma"` with this, and save:

```toml
balancer = "round_robin"
```

After a few seconds, ballast logs `config reloaded`. Now break 9003 again. With round robin it keeps
its full share until five failures in a row open the circuit.

## Next

Replace the simulated servers with your own. [Configuration](configuration.md) explains every setting,
and [Running in production](production.md) covers systemd, HTTPS and safe upgrades.
