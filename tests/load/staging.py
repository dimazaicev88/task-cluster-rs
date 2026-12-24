#!/usr/bin/env python3
"""Run the stage-8 load scenario against real LXC workers over SSH."""

import argparse
import concurrent.futures
import json
import os
import random
import subprocess
import time
import urllib.request
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Target:
    host: str
    queue: str
    replica: int
    concurrency: int

    @property
    def instance(self) -> str:
        return f"{self.queue}:{self.replica}"


def inventory(path: str) -> list[Target]:
    targets = []
    for number, raw in enumerate(Path(path).read_text().splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        fields = line.split()
        if len(fields) not in (3, 4):
            raise ValueError(f"{path}:{number}: expected HOST QUEUE REPLICA [CONCURRENCY]")
        targets.append(Target(fields[0], fields[1], int(fields[2]), int(fields[3]) if len(fields) == 4 else 1))
    if not targets:
        raise ValueError("inventory is empty")
    return targets


def remote(host: str, command: str) -> str:
    result = subprocess.run(
        ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", host, command],
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout


def start_target(target: Target, restart: bool) -> None:
    time.sleep(random.uniform(0, 5))
    action = "restart" if restart else "start"
    remote(
        target.host,
        f"systemctl {action} taskcluster-worker@{target.instance}.service && "
        f"systemctl start taskcluster-worker-update@{target.instance}.path",
    )


def fleet_command(targets: list[Target], parallel: int, restart: bool) -> None:
    with concurrent.futures.ThreadPoolExecutor(max_workers=parallel) as executor:
        futures = [executor.submit(start_target, target, restart) for target in targets]
        for future in concurrent.futures.as_completed(futures):
            future.result()


def request(args: argparse.Namespace, path: str) -> bytes:
    req = urllib.request.Request(args.server_url.rstrip("/") + path)
    if args.api_token:
        req.add_header("Authorization", f"Bearer {args.api_token}")
    with urllib.request.urlopen(req, timeout=15) as response:
        return response.read()


def metric(args: argparse.Namespace, name: str) -> float:
    for line in request(args, "/metrics").decode().splitlines():
        metric_name, separator, value = line.partition(" ")
        if separator and metric_name == name:
            return float(value)
    raise RuntimeError(f"metric {name} is missing")


def verify(args: argparse.Namespace, targets: list[Target]) -> None:
    expected = {(target.host, target.queue) for target in targets}
    response = json.loads(request(args, "/v1/workers"))
    workers = response.get("workers", response if isinstance(response, list) else [])
    online = [worker for worker in workers if worker.get("status") == "online" and worker.get("queue") in {queue for _, queue in expected}]
    if len(online) < args.expect_workers:
        raise RuntimeError(f"only {len(online)} of {args.expect_workers} workers are online")

    first = metric(args, "worker_heartbeat_total")
    time.sleep(args.heartbeat_sample_seconds)
    rate = (metric(args, "worker_heartbeat_total") - first) / args.heartbeat_sample_seconds
    expected_rate = args.expect_workers / 5
    if rate < expected_rate * 0.8 or rate > expected_rate * 1.25:
        raise RuntimeError(f"heartbeat rate {rate:.1f}/s is outside the expected range around {expected_rate:.1f}/s")

    capacities = defaultdict(int)
    for target in targets:
        capacities[target.queue] += target.concurrency
    for queue, capacity in capacities.items():
        consumer = "WORKERS_" + queue.upper()
        info = json.loads(remote(args.nats_host, f"nats consumer info JOBS {consumer} --json"))
        config = info.get("config", info)
        required = (capacity * 3 + 1) // 2
        for field in ("max_ack_pending", "max_waiting"):
            if int(config.get(field, 0)) < required:
                raise RuntimeError(f"{consumer} {field}={config.get(field)} is below {required}")
    print(json.dumps({"online": len(online), "heartbeat_per_second": rate, "consumer_capacity": capacities}, default=dict))


def benchmark(args: argparse.Namespace, extra_env: dict[str, str]) -> None:
    environment = os.environ.copy()
    environment.update({
        "SERVER_GRPC_ADDR": args.grpc_addr,
        "SERVER_HTTP_URL": args.server_url,
        "SERVER_API_TOKEN": args.api_token,
        "BENCH_REQUESTS": str(args.backlog),
        "BENCH_CONCURRENCY": str(args.grpc_concurrency),
    })
    environment.update(extra_env)
    subprocess.run(
        ["cargo", "run", "--release", "-p", "taskcluster-load", "--bin", "grpc_benchmark"],
        cwd=Path(__file__).parents[2],
        env=environment,
        check=True,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("start", "verify", "reconnect", "backlog", "busy"))
    parser.add_argument("--inventory", required=True, help="HOST QUEUE REPLICA [CONCURRENCY] per line")
    parser.add_argument("--expect-workers", type=int, default=2000)
    parser.add_argument("--server-url", default="http://127.0.0.1:8080")
    parser.add_argument("--grpc-addr", default="http://127.0.0.1:50051")
    parser.add_argument("--api-token", default=os.environ.get("SERVER_API_TOKEN", ""))
    parser.add_argument("--nats-host", required=True)
    parser.add_argument("--parallel", type=int, default=64)
    parser.add_argument("--heartbeat-sample-seconds", type=int, default=15)
    parser.add_argument("--backlog", type=int, default=100000)
    parser.add_argument("--grpc-concurrency", type=int, default=200)
    args = parser.parse_args()
    targets = inventory(args.inventory)
    if len(targets) != args.expect_workers:
        raise ValueError(f"inventory contains {len(targets)} workers, expected {args.expect_workers}")

    if args.command == "start":
        fleet_command(targets, args.parallel, restart=False)
    elif args.command == "reconnect":
        fleet_command(targets, args.parallel, restart=True)
    elif args.command == "verify":
        verify(args, targets)
    elif args.command == "backlog":
        benchmark(args, {})
    elif args.command == "busy":
        process = concurrent.futures.ThreadPoolExecutor(max_workers=1).submit(
            benchmark,
            args,
            {"BENCH_KIND": "example.blocking", "BENCH_PAYLOAD_JSON": '{"duration_ms":30000}'},
        )
        while not process.done():
            verify(args, targets)
        process.result()
        verify(args, targets)


if __name__ == "__main__":
    main()
