# Introduction

ballast is an HTTP load balancer. Clients connect to it, and it passes each request on to one of
your servers, which this guide calls *upstreams*. It decides by watching how they do:

- An upstream that slows down gets fewer requests, in proportion to how slow it is.
- An upstream that keeps failing gets none, until a few test requests succeed.
- A request that fails on one upstream is tried on another, if repeating it is harmless.
- When more arrives than ballast may take on, it refuses the excess at once, so that the requests it
  accepted still finish on time.

It is a single program with one configuration file. It has no database, no cluster and no agents.

## Is it for you?

ballast fits well when you run several copies of an HTTP service, and want slow or broken copies to
be avoided without anyone stepping in.

It leaves some things out on purpose:

| Not included | What to do instead |
|:--|:--|
| HTTPS | Put a TLS terminator in front. See [Running in production](production.md#https). |
| WebSocket and other upgrades | Route these around ballast. |
| Caching | Use a CDN or a cache in front. |
| Retrying requests that change something | Retry in the client, which knows whether that is safe. ballast retries only [harmless ones](configuration.md#retries). |

ballast is at version 0.1. Read the [known limitations](architecture.md#10-known-limitations) before
you depend on it.

## Where to go next

- [Getting started](getting-started.md) takes about five minutes. You will break a server and
  watch the traffic move away from it.
- [Configuration](configuration.md) explains every setting.
- [Architecture](architecture.md) explains why ballast works the way it does.
