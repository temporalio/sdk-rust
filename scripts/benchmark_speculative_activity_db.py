#!/usr/bin/env python3
"""Compare server persistence calls for hundred-activity workflows.

Start the modified Temporal server with Prometheus metrics, then run this script.
It runs the same number of workflows with the speculative worker option off and on.
"""

import argparse
import os
import re
import subprocess
import time
from collections import defaultdict
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import urlopen


METRIC = re.compile(
    r'^(persistence_requests|visibility_persistence_requests)(?:_total)?\{([^}]*)\}\s+(\d+(?:\.\d+)?)$'
)
LABEL = re.compile(r'(\w+)="((?:\\.|[^"])*)"')


def snapshot(url):
    with urlopen(url, timeout=10) as response:
        body = response.read().decode("utf-8")
    counters = defaultdict(float)
    for line in body.splitlines():
        match = METRIC.fullmatch(line)
        if not match:
            continue
        labels = dict(LABEL.findall(match.group(2)))
        counters[(match.group(1), labels.get("operation", "unknown"))] += float(match.group(3))
    if not counters:
        raise RuntimeError(f"No persistence request counters found at {url}")
    return counters


def ensure_namespace(server):
    address = urlparse(server).netloc
    command = ["temporal", "operator", "namespace"]
    describe = command + ["describe", "--namespace", "default", "--address", address]
    result = subprocess.run(describe, capture_output=True, text=True, timeout=15, check=False)
    if result.returncode == 0:
        return
    subprocess.run(
        command + ["create", "--namespace", "default", "--address", address],
        check=True,
        timeout=15,
    )
    for _ in range(30):
        result = subprocess.run(describe, capture_output=True, timeout=15, check=False)
        if result.returncode == 0:
            return
        time.sleep(1)
    raise RuntimeError("The default namespace did not become available")


def run_mode(mode, workflows, concurrency, server, metrics, settle):
    time.sleep(settle)
    before = snapshot(metrics)
    env = os.environ.copy()
    env.update(
        TEMPORAL_SERVICE_ADDRESS=server,
        TEMPORAL_PROGRESS_SERVER="1",
        TEMPORAL_PROGRESS_BENCHMARK_WORKFLOWS=str(workflows),
        TEMPORAL_PROGRESS_BENCHMARK_CONCURRENCY=str(concurrency),
        TEMPORAL_PROGRESS_BENCHMARK_SPECULATIVE=mode,
    )
    started = time.monotonic()
    result = subprocess.run(
        [
            "cargo",
            "integ-test",
            "-s",
            "external",
            "--",
            "hundred_activity_db_load_benchmark",
            "--nocapture",
        ],
        cwd=Path(__file__).resolve().parents[1],
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=900,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(f"{mode} run failed:\n" + "\n".join(result.stdout.splitlines()[-70:]))
    benchmark_line = next(
        (line for line in result.stdout.splitlines() if line.startswith("benchmark mode=")),
        None,
    )
    if benchmark_line is None:
        raise RuntimeError(f"{mode} run did not report a benchmark result")
    time.sleep(settle)
    after = snapshot(metrics)
    delta = {key: after[key] - before[key] for key in before.keys() | after.keys()}
    if any(value < 0 for value in delta.values()):
        raise RuntimeError("Persistence counters reset during the benchmark")
    return delta, time.monotonic() - started, benchmark_line


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workflows", type=int, default=100)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--server", default="http://127.0.0.1:7233")
    parser.add_argument("--metrics", default="http://127.0.0.1:8000/metrics")
    parser.add_argument("--settle-seconds", type=float, default=2)
    args = parser.parse_args()
    if args.workflows <= 0:
        parser.error("--workflows must be positive")
    if args.concurrency <= 0:
        parser.error("--concurrency must be positive")
    ensure_namespace(args.server)
    snapshot(args.metrics)

    runs = {}
    for mode in ("false", "true"):
        print(
            f"Running {args.workflows} workflows with speculative={mode}, "
            f"concurrency={args.concurrency}",
            flush=True,
        )
        runs[mode] = run_mode(
            mode, args.workflows, args.concurrency, args.server, args.metrics, args.settle_seconds
        )
        print(runs[mode][2], flush=True)

    off, on = runs["false"][0], runs["true"][0]
    keys = off.keys() | on.keys()
    print("\nPersistence API calls (all server services)")
    print(f"{'operation':46} {'off':>10} {'on':>10} {'change':>10}")
    for metric, operation in sorted(
        keys, key=lambda key: max(off.get(key, 0), on.get(key, 0)), reverse=True
    )[:20]:
        left, right = off.get((metric, operation), 0), on.get((metric, operation), 0)
        label = ("visibility/" if metric.startswith("visibility") else "") + operation
        change = f"{(right / left - 1) * 100:+.1f}%" if left else "n/a"
        print(f"{label[:46]:46} {left:10.0f} {right:10.0f} {change:>10}")
    for metric in ("persistence_requests", "visibility_persistence_requests"):
        left = sum(value for (name, _), value in off.items() if name == metric)
        right = sum(value for (name, _), value in on.items() if name == metric)
        change = f"{(right / left - 1) * 100:+.1f}%" if left else "n/a"
        print(f"{metric:46} {left:10.0f} {right:10.0f} {change:>10}")
    update_key = ("persistence_requests", "UpdateWorkflowExecution")
    print(
        f"UpdateWorkflowExecution per completed workflow: "
        f"{off.get(update_key, 0) / args.workflows:.2f} off, "
        f"{on.get(update_key, 0) / args.workflows:.2f} on"
    )
    print(f"Per completed workflow: {sum(off.values()) / args.workflows:.1f} off, "
          f"{sum(on.values()) / args.workflows:.1f} on")


if __name__ == "__main__":
    main()
