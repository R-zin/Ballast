// A small model of ballast for the hero, with no drawing in it. The rules are the ones in
// src/balancer/mod.rs, src/middleware/circuit_breaker.rs and src/proxy/handler.rs; the times are
// stretched so that people can watch: a healthy response takes over a second here instead of a few
// milliseconds.

const TIE_BAND = 1.25;
const DECAY = 4;
const FAILURE_THRESHOLD = 5;
const OPEN_SECONDS = 4;
const PROBES = 2;
const FAILURE_COUNTS_AS = 7; // Seconds of latency that a failure is recorded as.

const RESPONSE = {
  healthy: { seconds: 1.4, ok: true },
  slow: { seconds: 7, ok: true },
  failing: { seconds: 1, ok: false },
};

export class Sim {
  constructor(names, random = Math.random) {
    this.random = random;
    this.now = 0;
    this.rate = 13;
    this.adaptive = true;
    this.ticket = 0;
    this.untilNext = 0;
    this.nextId = 0;
    this.served = 0;
    this.failed = 0;
    this.requests = [];
    this.upstreams = names.map((name) => ({
      name, mode: 'healthy', latency: null, updated: 0, inFlight: 0, recentErrors: 0,
      circuit: 'closed', failures: 0, until: 0, probesLeft: 0, probesPassed: 0,
    }));
  }

  // Advances by `dt` seconds. Returns what happened, for the drawing.
  step(dt) {
    this.now += dt;
    const events = [];
    this.untilNext -= dt;
    while (this.untilNext <= 0) {
      // Exponential gaps: requests come in clumps, as real traffic does.
      this.untilNext += -Math.log(1 - this.random()) / this.rate;
      events.push(this.arrive());
    }
    for (const request of this.requests) {
      if (request.end <= this.now) events.push(...this.finish(request));
    }
    this.requests = this.requests.filter((request) => !request.done);
    for (const upstream of this.upstreams) {
      upstream.recentErrors *= Math.exp(-dt / 1.6);
      if (upstream.circuit === 'open' && this.now >= upstream.until) {
        Object.assign(upstream, { circuit: 'half-open', probesLeft: PROBES, probesPassed: 0 });
      }
    }
    return events;
  }

  arrive() {
    const to = this.pick();
    if (to < 0) {
      this.served += 1;
      this.failed += 1;
      return { type: 'refused' };
    }
    return this.send(to);
  }

  // `tried` is the upstream that already failed this request, if this is its second try.
  send(to, tried = -1) {
    const upstream = this.upstreams[to];
    if (upstream.circuit === 'half-open') upstream.probesLeft -= 1;
    upstream.inFlight += 1;
    const { seconds, ok } = RESPONSE[upstream.mode];
    const request = {
      id: this.nextId++, to, tried, ok, start: this.now,
      end: this.now + seconds * (0.7 + 0.6 * this.random()), done: false,
    };
    this.requests.push(request);
    return { type: 'sent', request };
  }

  finish(request) {
    const upstream = this.upstreams[request.to];
    request.done = true;
    upstream.inFlight -= 1;
    if (!request.ok) upstream.recentErrors += 1;
    this.learn(upstream, request);
    const events = [{ type: 'finished', request }];
    const other = this.adaptive && !request.ok && request.tried < 0 ? this.pick(request.to) : -1;
    if (other >= 0) {
      events.push(this.send(other, request.to));
    } else {
      this.served += 1;
      if (!request.ok) this.failed += 1;
    }
    return events;
  }

  learn(upstream, { ok, start }) {
    const sample = ok ? this.now - start : FAILURE_COUNTS_AS;
    const keep = upstream.latency === null ? 0 : this.kept(upstream);
    upstream.latency = (upstream.latency ?? 0) * keep + sample * (1 - keep);
    upstream.updated = this.now;
    if (!this.adaptive || upstream.circuit === 'open') return;
    if (upstream.circuit === 'half-open') {
      if (!ok) this.open(upstream);
      else if (++upstream.probesPassed >= PROBES) this.close(upstream);
    } else {
      upstream.failures = ok ? 0 : upstream.failures + 1;
      if (upstream.failures >= FAILURE_THRESHOLD) this.open(upstream);
    }
  }

  open(upstream) {
    Object.assign(upstream, { circuit: 'open', until: this.now + OPEN_SECONDS, failures: 0 });
  }

  close(upstream) {
    Object.assign(upstream, { circuit: 'closed', failures: 0, latency: null });
  }

  setAdaptive(adaptive) {
    this.adaptive = adaptive;
    this.upstreams.forEach((upstream) => this.close(upstream));
  }

  kept(upstream) {
    return Math.exp((upstream.updated - this.now) / DECAY);
  }

  // A second try goes to another upstream, never to one that is being tested, and takes no turn.
  pick(tried = -1) {
    const ticket = tried < 0 ? this.ticket++ : this.ticket;
    const all = this.upstreams.map((_, i) => i);
    if (!this.adaptive) return all[ticket % all.length];
    const able = all.filter((i) => {
      const { circuit, probesLeft } = this.upstreams[i];
      return i !== tried && (circuit === 'closed' || (tried < 0 && circuit === 'half-open' && probesLeft > 0));
    });
    if (!able.length) return -1;
    // Probes first: otherwise a recovering upstream might wait for its turn for a long time.
    const probe = able.find((i) => this.upstreams[i].circuit === 'half-open');
    if (probe !== undefined) return probe;
    const known = able.map((i) => this.latency(i)).filter((latency) => latency !== null);
    const assumed = known.length ? known.reduce((a, b) => a + b) / known.length : 1;
    const score = (i) => ((this.latency(i) ?? assumed) + 0.1) * (this.upstreams[i].inFlight + 1);
    const limit = Math.min(...able.map(score)) * TIE_BAND;
    const best = able.filter((i) => score(i) <= limit);
    return best[ticket % best.length];
  }

  latency(i) {
    const upstream = this.upstreams[i];
    return upstream.latency === null ? null : upstream.latency * this.kept(upstream);
  }
}
