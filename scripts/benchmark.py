#!/usr/bin/env python3
"""Benchmark ThermoGrid's direct and batched ingestion in fresh Compose stacks."""

import argparse
import csv
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import statistics
import subprocess
import threading
import time


ROOT = Path(__file__).resolve().parents[1]
SERVICES = ("backend", "postgres", "mosquitto")
SUMMARY = re.compile(
    r"^Fleet summary requested=(\d+) connected=(\d+) peak_connected=(\d+) "
    r"failed=(\d+) attempted=(\d+) acknowledged=(\d+)$", re.MULTILINE
)
WINDOW = re.compile(r"^Benchmark window start=(\S+) end=(\S+)$", re.MULTILINE)
BATCH_STATS = re.compile(r"Batch stats peak_queued=(\d+) peak_writers=(\d+) queue_full_waits=(\d+)")
MEMORY = re.compile(r"([\d.]+)(B|KiB|MiB|GiB|TiB)")


def utc_now():
    return datetime.now(timezone.utc)


def docker(command, *, timeout=30, **kwargs):
    return subprocess.run(
        ["docker", *command], cwd=ROOT, text=True, check=True, timeout=timeout, **kwargs
    ).stdout


def wait_for_subscription(compose):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        logs = docker([*compose, "logs", "--no-color", "--tail", "50", "backend"], capture_output=True)
        if "Subscribed to telemetry at thermogrid/v1/devices/+/telemetry" in logs:
            return
        time.sleep(0.5)
    raise RuntimeError("the Java MQTT subscription did not become ready")


def sample_resources(containers, stop, samples, errors):
    while not stop.is_set():
        start = utc_now()
        try:
            output = docker(
                ["stats", "--no-stream", "--format", "{{json .}}", *containers.values()],
                timeout=8, capture_output=True,
            )
            end = utc_now()
            for line in output.splitlines():
                row = json.loads(line)
                memory = MEMORY.fullmatch(row["MemUsage"].split(" / ")[0])
                if memory is None or row["CPUPerc"] == "--":
                    raise ValueError(f"unavailable stats for {row['Name']}")
                unit = ("B", "KiB", "MiB", "GiB", "TiB").index(memory[2])
                samples.append({
                    "sample_start_utc": start.isoformat(),
                    "sample_end_utc": end.isoformat(),
                    "container": row["Name"],
                    "cpu_percent": float(row["CPUPerc"].rstrip("%")),
                    "memory_bytes": round(float(memory[1]) * 1024 ** unit),
                })
        except (subprocess.SubprocessError, ValueError, KeyError) as error:
            errors.append(getattr(error, "stderr", None) or str(error))
        stop.wait(0.5)


def summarize_resources(samples, project, start, end):
    start = datetime.fromisoformat(start.replace("Z", "+00:00"))
    end = datetime.fromisoformat(end.replace("Z", "+00:00"))
    summary = {}
    for service in SERVICES:
        selected = [
            row for row in samples
            if row["container"] == f"{project}-{service}-1"
            and datetime.fromisoformat(row["sample_start_utc"]) >= start
            and datetime.fromisoformat(row["sample_end_utc"]) <= end
        ]
        if selected:
            summary[service] = {
                "samples": len(selected),
                "mean_cpu_percent": round(statistics.mean(row["cpu_percent"] for row in selected), 2),
                "peak_cpu_percent": max(row["cpu_percent"] for row in selected),
                "peak_memory_mib": round(max(row["memory_bytes"] for row in selected) / 1024 ** 2, 2),
            }
        else:
            summary[service] = {"samples": 0}
    return summary


def write_resource_samples(directory, samples, errors):
    with (directory / "resources.csv").open("w", newline="") as output:
        fields = ("sample_start_utc", "sample_end_utc", "container", "cpu_percent", "memory_bytes")
        writer = csv.DictWriter(output, fields)
        writer.writeheader()
        writer.writerows(samples)
    if errors:
        (directory / "resource-errors.log").write_text("\n".join(errors) + "\n")


def run_workload(compose, options, devices, directory):
    containers = {
        service: docker([*compose, "ps", "-q", service], capture_output=True).strip()
        for service in SERVICES
    }
    if not all(containers.values()):
        raise RuntimeError("could not identify every benchmark container")

    stop = threading.Event()
    samples, errors = [], []
    sampler = threading.Thread(target=sample_resources, args=(containers, stop, samples, errors))
    sampler.start()
    try:
        with (directory / "simulator.log").open("w") as output:
            workload = subprocess.run(
                ["docker", *compose, "run", "--rm", "--no-deps", "-T", "simulator",
                 "-device-id", "benchmark", "-devices", str(devices),
                 "-interval", f"{options.interval_ms}ms", "-warmup", f"{options.warmup}s",
                 "-duration", f"{options.seconds}s"],
                cwd=ROOT, stdout=output, stderr=subprocess.STDOUT,
                timeout=options.warmup + options.seconds + 60,
            )
    finally:
        stop.set()
        sampler.join()
        write_resource_samples(directory, samples, errors)

    log = (directory / "simulator.log").read_text()
    fleet, window = SUMMARY.search(log), WINDOW.search(log)
    if not fleet or not window:
        raise RuntimeError(f"missing simulator counters or timestamps in {directory / 'simulator.log'}")
    keys = ("requested", "connected", "peak_connected", "failed_devices", "attempted", "acknowledged")
    return workload.returncode, dict(zip(keys, map(int, fleet.groups()))), window.groups(), samples


def run_case(project, mode, options, devices, repetition, directory):
    compose = ["compose", "-p", project, "-f", "compose.yaml", "-f", "compose.benchmark.yaml", "--profile", "tools"]
    directory.mkdir()
    try:
        print(f"Starting {mode} with {devices} devices, repeat {repetition}", flush=True)
        settings = {
            "THERMOGRID_INGESTION_MODE": mode,
            "THERMOGRID_INGESTION_BATCH_SIZE": str(options.batch_size),
            "THERMOGRID_INGESTION_FLUSH_MS": str(options.flush_ms),
            "THERMOGRID_INGESTION_WORKERS": str(options.workers),
            "THERMOGRID_INGESTION_QUEUE_CAPACITY": str(options.queue_capacity),
        }
        docker([*compose, "up", "--build", "--wait", "backend"], env={**os.environ, **settings}, timeout=600)
        docker([*compose, "build", "simulator"], timeout=600)
        wait_for_subscription(compose)
        exit_code, fleet, (start, end), samples = run_workload(compose, options, devices, directory)
        # Keep the observation deadline the same even when some readings never commit.
        deadline = datetime.fromisoformat(end.replace("Z", "+00:00")) + timedelta(seconds=options.drain)
        time.sleep(max(0, (deadline - utc_now()).total_seconds()))
        report = json.loads(docker(
            [*compose, "exec", "-T", "postgres", "psql", "-XAt", "-U", "thermogrid", "-d", "thermogrid",
             "-v", "ON_ERROR_STOP=1", "-v", "device_prefix=benchmark",
             "-v", f"window_start={start}", "-v", f"window_end={end}",
             "-v", f"drain_end={deadline.isoformat()}"],
            input=(ROOT / "scripts" / "baseline-report.sql").read_text(), capture_output=True,
        ))
        # The batched backend logs its queue and worker counters on shutdown.
        docker([*compose, "stop", "--timeout", "5", "backend"], capture_output=True)
        backend_log = docker([*compose, "logs", "--no-color", "backend"], capture_output=True)
        (directory / "backend.log").write_text(backend_log)
        broker_log = docker([*compose, "logs", "--no-color", "mosquitto"], capture_output=True)
        (directory / "broker.log").write_text(broker_log)
        matches = BATCH_STATS.findall(backend_log)
        queue_stats = None
        if mode == "batch" and matches:
            keys = ("peak_observed_queue_depth", "peak_active_writers", "queue_full_waits")
            queue_stats = dict(zip(keys, map(int, matches[-1])))

        summary = {
            "architecture": "direct-write" if mode == "direct" else "batched-write",
            "repetition": repetition,
            "interval_ms": options.interval_ms,
            "warmup_seconds": options.warmup,
            "measurement_seconds": options.seconds,
            "drain_seconds": options.drain,
            "window_start_utc": start,
            "window_end_utc": end,
            "simulator_exit_code": exit_code,
            "target_readings_per_second": round(devices * 1000 / options.interval_ms, 2),
            "actual_attempted_per_second": round(fleet["attempted"] / options.seconds, 2),
            "persisted_per_second_in_window": round(report["committed_in_window"] / options.seconds, 2),
            "attempts_without_ack": fleet["attempted"] - fleet["acknowledged"],
            "attempts_without_observed_row": fleet["attempted"] - report["unique_events"],
            "backend_insert_failures": backend_log.count("Telemetry insert failed for event "),
            "backend_invalid_messages": backend_log.count("Discarding invalid telemetry on "),
            "batch_pipeline_failures": backend_log.count("Telemetry batch pipeline failed"),
            "batch_configuration": {
                "batch_size": options.batch_size,
                "flush_ms": options.flush_ms,
                "workers": options.workers,
                "queue_capacity": options.queue_capacity,
            } if mode == "batch" else None,
            "application_queue": queue_stats,
            **fleet,
            **report,
            "resources": summarize_resources(samples, project, start, end),
        }
        (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        label = "BASELINE" if mode == "direct" else "BATCH"
        print(label + " " + json.dumps(summary, separators=(",", ":")), flush=True)
        return (fleet["attempted"] > 0 and exit_code == 0 and summary["batch_pipeline_failures"] == 0
                and (mode == "direct" or queue_stats is not None))
    finally:
        # This project and its database were created for this benchmark run.
        try:
            docker([*compose, "down", "--volumes"], timeout=60, capture_output=True)
        except (OSError, subprocess.SubprocessError) as error:
            print(f"Could not clean up benchmark project {project}: {error}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("direct", "batch", "both"), default="direct")
    parser.add_argument("--devices", nargs="+", type=int, default=[100, 500])
    parser.add_argument("--interval-ms", type=int, default=1000)
    parser.add_argument("--warmup", type=int, default=5, help="warm-up seconds")
    parser.add_argument("--seconds", type=int, default=15, help="measurement seconds")
    parser.add_argument("--drain", type=int, default=5, help="seconds to wait for late commits")
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--batch-size", type=int, default=16)
    parser.add_argument("--flush-ms", type=int, default=2)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--queue-capacity", type=int, default=256)
    options = parser.parse_args()
    if min(*options.devices, options.interval_ms, options.seconds, options.repeats) < 1:
        parser.error("devices, interval, measurement length and repeats must be positive")
    if min(options.warmup, options.drain) < 0:
        parser.error("warm-up and drain must be nonnegative")
    if min(options.batch_size, options.flush_ms, options.workers, options.queue_capacity) < 1:
        parser.error("batch size, flush time, workers and queue capacity must be positive")

    stamp = utc_now().strftime("%Y%m%d-%H%M%S")
    session_id = f"{stamp}-{os.getpid()}"
    results = ROOT / "benchmark-results" / session_id
    results.mkdir(parents=True)
    print(f"Benchmark files: {results}", flush=True)
    engine = json.loads(docker(
        ["info", "--format", '{"cpus":{{.NCPU}},"memory_bytes":{{.MemTotal}},"architecture":{{json .Architecture}},"server_version":{{json .ServerVersion}}}'],
        capture_output=True,
    ))
    versions = docker(["compose", "version", "--short"], capture_output=True).strip()
    (results / "environment.json").write_text(json.dumps(
        {"docker_engine": engine, "compose_version": versions, "workload": vars(options)}, indent=2
    ) + "\n")

    successful = True
    modes = ("direct", "batch") if options.mode == "both" else (options.mode,)
    for case, devices in enumerate(options.devices, 1):
        for repeat in range(1, options.repeats + 1):
            for mode in modes:
                successful &= run_case(
                    f"thermogrid-bench-{session_id}-{case}-{repeat}-{mode}", mode, options, devices, repeat,
                    results / f"case-{case}-devices-{devices}-run-{repeat}-{mode}",
                )
    return 0 if successful else 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        raise SystemExit(getattr(error, "stderr", None) or str(error)) from error
