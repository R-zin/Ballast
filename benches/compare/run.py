#!/usr/bin/env python3
"""Compares ballast with other reverse proxies on this machine.

    benches/compare/run.py                                 everything, three rounds (about 20 minutes)
    benches/compare/run.py --only ballast nginx            some of the proxies
    benches/compare/run.py --tests throughput --rounds 1   some of the tests
    benches/compare/run.py --out results.json              also keep the numbers

Needs Linux, four CPU cores, and oha (https://github.com/hatoo/oha). Compares with those of nginx,
haproxy, envoy, traefik and caddy that are on the PATH.

Every proxy runs on one core, in front of the same three upstreams, with the configuration next to
this script: pooled upstream connections, no access log, 500 ms timeouts, up to two retries, health
checks where it has them, and five failures in a row take an upstream out for about 2 s. Retrying
requests that got a 5xx slows some of them down, so lines marked "fault tests only" are left out of
the other tests. ballast always runs with everything on.

The upstreams get a core of their own and the load generator gets two. Each round runs every proxy
once, so that a slow minute on a shared machine does not hit only one of them. Reports medians.
"""

import argparse
import contextlib
import json
import os
import pathlib
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent.parent
PROXY, MOCK, LOAD = "0", "1", "2,3"  # CPU cores.
URL = "http://127.0.0.1:18080/"
PORTS = [19001, 19002, 19003]
TICKS = os.sysconf("SC_CLK_TCK")

COMMANDS = {
    "ballast": ["{ballast}", "--config", "ballast.toml"],
    "nginx": ["nginx", "-p", ".", "-c", "nginx.conf", "-g", "daemon off; pid nginx.pid; worker_processes 1; user root;"],
    "haproxy": ["haproxy", "-db", "-f", "haproxy.cfg"],
    "envoy": ["envoy", "-c", "envoy.yaml", "--concurrency", "1", "--log-level", "off"],
    "traefik": ["traefik", "--configFile=traefik.yaml"],
    "caddy": ["caddy", "run", "--adapter", "caddyfile", "--config", "Caddyfile"],
}
VERSIONS = {
    "ballast": ["{ballast}", "--version"], "nginx": ["nginx", "-v"], "haproxy": ["haproxy", "-v"],
    "envoy": ["envoy", "--version"], "traefik": ["traefik", "version"], "caddy": ["caddy", "version"],
}
# Every fault lasts from second 2 to second 8 of a 10 s run, and hits one upstream.
FAULTS = {"errors": "error", "hang": "hang", "slow": "slow"}
TESTS = ["throughput", "latency", *FAULTS]


def pinned(cores, command, **options):
    return subprocess.Popen(["taskset", "-c", cores, *command], **options)


def family(pid):
    """A process and its descendants: nginx does its work in a child."""
    found = [pid]
    for parent in found:
        with contextlib.suppress(OSError):
            for task in pathlib.Path(f"/proc/{parent}/task").iterdir():
                found += map(int, (task / "children").read_text().split())
    return found


def cpu_seconds(pid):
    total = 0
    for one in family(pid):
        with contextlib.suppress(OSError):
            fields = pathlib.Path(f"/proc/{one}/stat").read_text().rsplit(")", 1)[1].split()
            total += int(fields[11]) + int(fields[12])
    return total / TICKS


def memory_mib(pid):
    total = 0
    for one in family(pid):
        with contextlib.suppress(OSError):
            for line in pathlib.Path(f"/proc/{one}/smaps_rollup").read_text().splitlines():
                if line.startswith("Pss:"):
                    total += int(line.split()[1])
    return total / 1024


def get(url, method="GET"):
    with urllib.request.urlopen(urllib.request.Request(url, method=method), timeout=2) as response:
        return response.read()


@contextlib.contextmanager
def running(process, url):
    try:
        for _ in range(100):
            with contextlib.suppress(OSError):
                get(url)
                break
            if process.poll() is not None:
                sys.exit(f"{process.args[3]} stopped with code {process.returncode}")
            time.sleep(0.1)
        else:
            sys.exit(f"{process.args[3]} did not become ready")
        yield process.pid
    finally:
        process.terminate()
        process.wait(10)


def load(seconds, connections, rate=None, url=URL):
    command = ["oha", "--no-tui", "--output-format", "json", "-z", f"{seconds}s", "-c", str(connections)]
    if rate:
        # The correction counts the wait of requests that could not be sent on time.
        command += ["-q", str(rate), "--latency-correction"]
    out = subprocess.run(["taskset", "-c", LOAD, *command, url], capture_output=True, check=True).stdout
    result = json.loads(out)
    codes = result["statusCodeDistribution"]
    # Requests cut off by the end of the run are not failures.
    broken = sum(n for why, n in result["errorDistribution"].items() if "deadline" not in why)
    total = sum(codes.values()) + broken
    return {
        "requests": total,
        "rps": total / result["summary"]["total"],
        "failed": (total - codes.get("200", 0)) / total,
        "p50_ms": result["latencyPercentiles"]["p50"] * 1000,
        "p99_ms": result["latencyPercentiles"]["p99"] * 1000,
        "p999_ms": result["latencyPercentiles"]["p99.9"] * 1000,
    }


def inject(mode):
    time.sleep(2)
    get(f"http://127.0.0.1:{PORTS[2]}/_mock/{mode}", "POST")
    time.sleep(6)
    get(f"http://127.0.0.1:{PORTS[2]}/_mock/ok", "POST")


def measure(test, name, options, directory):
    upstream_ms = "0" if test == "throughput" else "5"
    mock = [str(ROOT / "target/release/examples/mock_upstream"), *map(str, PORTS), "--latency-ms", upstream_ms]
    quiet = {"stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
    with running(pinned(MOCK, mock, **quiet), f"http://127.0.0.1:{PORTS[0]}/"):
        if name == "direct":
            url = f"http://127.0.0.1:{PORTS[0]}/"
            load(1, 128, url=url)
            return load(options.seconds, 128, options.rate, url)
        for file in [ROOT / "benches/ballast.toml", *HERE.iterdir()]:
            if file.is_file():
                lines = file.read_text().splitlines(keepends=True)
                kept = [l for l in lines if test in FAULTS or not l.endswith("# fault tests only\n")]
                pathlib.Path(directory, file.name).write_text("".join(kept))
        command = [part.format(ballast=options.ballast) for part in COMMANDS[name]]
        env = {**os.environ, "HOME": directory, "XDG_CONFIG_HOME": directory, "XDG_DATA_HOME": directory, "RUST_LOG": "error"}
        with running(pinned(PROXY, command, cwd=directory, env=env, **quiet), URL) as pid:
            time.sleep(1.5)  # For the first health checks.
            load(1, 128)
            before = cpu_seconds(pid)
            if test == "throughput":
                result = load(options.seconds, 128)
            elif test == "latency":
                result = load(options.seconds, 128, options.rate)
            else:
                chaos = threading.Thread(target=inject, args=[FAULTS[test]])
                chaos.start()
                # Enough connections that a stalled upstream does not hold up the load itself.
                result = load(10, 1000, options.fault_rate)
                chaos.join()
            result["cpu_us"] = (cpu_seconds(pid) - before) / result["requests"] * 1e6
            result["memory_mib"] = memory_mib(pid)
            return result


def version(name, options):
    command = [part.format(ballast=options.ballast) for part in VERSIONS[name]]
    done = subprocess.run(command, capture_output=True, text=True)
    words = (done.stdout + done.stderr).replace("/", " ").split()
    return next((w.lstrip("v") for w in words if w.lstrip("v")[:1].isdigit() and "." in w), "?")


def table(results):
    def cell(name, test, key, form):
        found = results.get(name, {}).get(test)
        return form.format(found[key]) if found else "–"
    columns = [
        ("Requests/s on one core", "throughput", "rps", "{:,.0f}"), ("CPU per request", "throughput", "cpu_us", "{:.1f} µs"),
        ("p50", "latency", "p50_ms", "{:.2f} ms"), ("p99", "latency", "p99_ms", "{:.2f} ms"),
        ("Errors: failed", "errors", "failed", "{:.3%}"), ("Hang: failed", "hang", "failed", "{:.3%}"),
        ("Hang: p99", "hang", "p99_ms", "{:.1f} ms"), ("Slow: p99", "slow", "p99_ms", "{:.1f} ms"),
        ("Memory", "latency", "memory_mib", "{:.0f} MiB"),
    ]
    lines = [["", *(c[0] for c in columns)], [":--", *["--:"] * len(columns)]]
    for name in results:
        lines.append([name, *("–" if name == "direct" and key in ("cpu_us", "memory_mib") else cell(name, test, key, form) for _, test, key, form in columns)])
    return "\n".join("| " + " | ".join(line) + " |" for line in lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--only", nargs="+", choices=list(COMMANDS), default=list(COMMANDS))
    parser.add_argument("--tests", nargs="+", choices=TESTS, default=TESTS)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--seconds", type=int, default=8, help="length of the throughput and latency runs")
    parser.add_argument("--rate", type=int, default=5000, help="requests per second in the latency test")
    parser.add_argument("--fault-rate", type=int, default=3000, help="requests per second in the fault tests")
    parser.add_argument("--ballast", default=str(ROOT / "target/release/ballast"), help="an existing binary")
    parser.add_argument("--out", type=pathlib.Path)
    options = parser.parse_args()
    if not shutil.which("oha"):
        sys.exit("oha is not installed: https://github.com/hatoo/oha")
    if (os.cpu_count() or 0) < 4:
        sys.exit("needs four CPU cores")
    subprocess.run(["cargo", "build", "--release", "--locked", "--quiet", "--bins", "--examples"], cwd=ROOT, check=True)
    options.ballast = os.path.abspath(options.ballast)

    names = [n for n in options.only if n == "ballast" or shutil.which(n) or print(f"{n} is not installed, skipping it", file=sys.stderr)]
    versions = {name: version(name, options) for name in names}
    runs = {}
    with tempfile.TemporaryDirectory() as directory:
        for turn in range(options.rounds):
            for test in options.tests:
                for name in (["direct"] if test == "latency" else []) + names:
                    result = measure(test, name, options, directory)
                    runs.setdefault(name, {}).setdefault(test, []).append(result)
                    print(f"{turn + 1}/{options.rounds} {test:10} {name:8} " + " ".join(f"{k}={v:.4g}" for k, v in result.items()), file=sys.stderr, flush=True)
    results = {
        name: {test: {key: statistics.median(r[key] for r in all_runs) for key in all_runs[0]} for test, all_runs in tests.items()}
        for name, tests in runs.items()
    }
    print(table(results))
    if options.out:
        machine = {"cpu": next((l.split(": ")[1] for l in open("/proc/cpuinfo") if l.startswith("model name")), "?"), "cores": os.cpu_count(), "kernel": platform.release()}
        report = {"date": time.strftime("%Y-%m-%d"), "machine": machine, "rounds": options.rounds, "rate": options.rate, "fault_rate": options.fault_rate, "versions": versions, "results": results, "runs": runs}
        options.out.write_text(json.dumps(report, indent=1) + "\n")


if __name__ == "__main__":
    main()
