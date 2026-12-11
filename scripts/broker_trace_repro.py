#!/usr/bin/env python3
"""Phase 2 of ``docs/BROKER_TRACE_PROTOCOL.md``: instrumented reproduction.

Runs the frozen phase-2 gate check, then (only if the gate passes) five
cycles of the committed one-down step on a brand-new Compose project with
fresh volumes, with librdkafka client debug tracing, 250 ms partition
metadata sampling, and controller-epoch capture per cycle. Finishes with a
single restart-and-fresh-group readback, exactly as the frozen protocol
specifies. This is corroboration only: not reproducing either failure in
5 cycles is a reportable result, not grounds to retune or retry.

Nothing here can change either 9 December scored result; both stay failed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import subprocess
import sys
import threading
import time
import traceback
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from broker_trace_study import (  # noqa: E402
    decode_metadata,
    parse_metadata,
    partition_trace,
    topic_ids,
)
from confluent_kafka import Consumer, Producer  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
PROTOCOL = ROOT / "docs/BROKER_TRACE_PROTOCOL.md"
EVIDENCE = ROOT / "bench/broker_trace_repro_2026-12-10.json"
PROJECT = "gamestream-trace-20261210"
TOPIC = "trace_probe_20261210"
IMAGE = "apache/kafka:3.9.1"
COMPOSE = ["docker", "compose", "-p", PROJECT, "-f", str(ROOT / "compose/compose.yaml")]
BROKERS = "127.0.0.1:19092,127.0.0.1:29092,127.0.0.1:39092"
SGT = timezone(timedelta(hours=8))
GATE_FREE_KIB = 12 * 1024 * 1024
ABORT_FREE_KIB = 9 * 1024 * 1024
CYCLES = 5


def now_sgt() -> datetime:
    return datetime.now(SGT)


def command(args: list[str], *, timeout: int = 90, env=None) -> str:
    return subprocess.run(args, cwd=ROOT, check=True, capture_output=True,
                          text=True, timeout=timeout, env=env).stdout


def free_kib() -> int:
    return int(command(["df", "-k", str(ROOT)]).splitlines()[-1].split()[3])


def check_gate() -> dict:
    """The protocol's own phase-2 gate, evaluated honestly at the moment this runs."""
    free = free_kib()
    sgt_now = now_sgt()
    cutoff = sgt_now.replace(hour=23, minute=45, second=0, microsecond=0)
    if sgt_now > cutoff:
        cutoff += timedelta(days=1)
    minutes_remaining = (cutoff - sgt_now).total_seconds() / 60
    return {
        "checked_at_sgt": sgt_now.isoformat(timespec="seconds"),
        "free_kib_observed": free,
        "free_gib_observed": round(free / 1024 / 1024, 2),
        "gate_free_kib_required": GATE_FREE_KIB,
        "disk_gate_passed": free >= GATE_FREE_KIB,
        "minutes_remaining_before_23_45_sgt": round(minutes_remaining, 1),
        "time_gate_passed": minutes_remaining >= 60,
        "time_gate_note": (
            "The protocol's '23:45 SGT' cutoff is a session work-window boundary from the "
            "10 December freeze, not a fixed calendar timestamp; evaluated here against "
            "today's 23:45 SGT, since the original moment ('at the moment phase 1 finishes') "
            "has already passed and the protocol names no date for this clause."
        ),
    }


def quorum_describe(container: str) -> tuple[str, int | None]:
    try:
        text = command(["docker", "exec", container, "/opt/kafka/bin/kafka-metadata-quorum.sh",
                        "--bootstrap-server", "localhost:9092", "describe", "--status"],
                       timeout=30)
    except subprocess.CalledProcessError as error:
        return f"ERROR: {error.stderr}", None
    epoch = None
    for line in text.splitlines():
        if line.startswith("LeaderEpoch:"):
            epoch = int(line.split(":", 1)[1].strip())
    return text, epoch


def broker1_container() -> str:
    return command([*COMPOSE, "ps", "-q", "broker1"]).strip()


def sample_partitions(admin: AdminClient, stop_event: threading.Event, out: list[dict]) -> None:
    while not stop_event.is_set():
        tick = now_sgt().isoformat(timespec="milliseconds")
        try:
            partitions = admin.list_topics(topic=TOPIC, timeout=2).topics[TOPIC].partitions
            rows = [{"partition": number, "leader": value.leader, "isr": sorted(value.isrs)}
                    for number, value in sorted(partitions.items())]
        except Exception as error:
            rows = [{"error": str(error)}]
        out.append({"at_sgt": tick, "partitions": rows})
        time.sleep(0.25)


def send(prefix: str, count: int, log_path: Path) -> dict:
    logger = logging.getLogger(f"trace.{prefix}")
    logger.setLevel(logging.DEBUG)
    logger.handlers.clear()
    handler = logging.FileHandler(log_path)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    logger.addHandler(handler)
    logger.propagate = False

    producer = Producer({
        "bootstrap.servers": BROKERS,
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": 8_000,
        "request.timeout.ms": 5_000,
        "retries": 1_000,
        "log_level": 3,
        "debug": "broker,msg,metadata,protocol,cgrp",
    }, logger=logger)
    delivered = []
    errors = []

    def callback(error, message):
        if error:
            errors.append(str(error))
        else:
            delivered.append(message.key().decode())

    started = time.perf_counter()
    for index in range(count):
        key = f"{prefix}-{index:04d}"
        producer.produce(TOPIC, key=key.encode(), value=key.encode(), on_delivery=callback)
        producer.poll(0)
    outstanding = producer.flush(15)
    handler.close()
    logger.removeHandler(handler)
    return {
        "attempted": count, "acknowledged": len(delivered), "keys": delivered,
        "errors": errors, "outstanding": outstanding,
        "seconds": round(time.perf_counter() - started, 3),
        "timed_out": any("_MSG_TIMED_OUT" in error or "Local: Message timed out" in error
                         for error in errors),
        "client_log": str(log_path),
    }


def read_keys(expected: int) -> dict:
    group = f"gamestream-trace-fresh-{uuid.uuid4()}"
    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "log_level": 3,
    })
    consumer.subscribe([TOPIC])
    keys: list[str] = []
    started = time.perf_counter()
    deadline = time.monotonic() + 45
    try:
        while len(keys) < expected and time.monotonic() < deadline:
            message = consumer.poll(0.5)
            if message is None:
                continue
            if message.error():
                break
            keys.append(message.key().decode())
    finally:
        consumer.close()
    return {"group_id": group, "expected": expected, "found": len(set(keys)),
            "unique_keys": sorted(set(keys)), "seconds": round(time.perf_counter() - started, 3),
            "hit_deadline": len(keys) < expected}


def wait_ready() -> None:
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        names = command([*COMPOSE, "ps", "-q", "broker1", "broker2", "broker3"]).splitlines()
        if len(names) == 3:
            all_ready = True
            for name in names:
                result = subprocess.run(["docker", "exec", name,
                                         "/opt/kafka/bin/kafka-topics.sh",
                                         "--bootstrap-server", "localhost:9092", "--list"],
                                        capture_output=True, timeout=15)
                all_ready &= result.returncode == 0
            if all_ready:
                return
        time.sleep(2)
    raise RuntimeError("three Kafka brokers did not become ready in 90 seconds")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-dir", type=Path, required=True)
    args = parser.parse_args()
    args.raw_dir.mkdir(parents=True, exist_ok=True)
    if EVIDENCE.exists():
        print(f"refusing to overwrite {EVIDENCE}")
        return 2

    report: dict = {
        "date_sgt": now_sgt().isoformat(timespec="seconds"),
        "study": "unscored broker/client trace study",
        "scored": False,
        "phase": 2,
        "protocol": str(PROTOCOL.relative_to(ROOT)),
        "protocol_sha256": hashlib.sha256(PROTOCOL.read_bytes()).hexdigest(),
        "commit_before_run": command(["git", "-C", str(ROOT), "rev-parse", "HEAD"]).strip(),
        "project": PROJECT, "topic": TOPIC, "image": IMAGE,
        "note": ("Phase 2, corroboration only. Reproducing a one-down timeout supports the "
                 "demonstrated mechanism; not reproducing one in 5 cycles is 'not reproduced in "
                 "5 cycles', which is not evidence the failure did not happen and does not "
                 "weaken Failure A. Both 9 December scored runs stay failed regardless of "
                 "outcome here."),
    }
    gate = check_gate()
    report["gate"] = gate
    if not (gate["disk_gate_passed"] and gate["time_gate_passed"]):
        report["status"] = "skipped"
        report["reason"] = "protocol's own phase-2 gate not met at the moment this run started"
        EVIDENCE.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps({"status": "skipped", "gate": gate}, indent=2))
        return 2

    image_id = command(["docker", "image", "inspect", IMAGE, "--format", "{{.Id}}"]).strip()
    report["image_id"] = image_id
    started = False
    report["status"] = "error"
    try:
        existing_vols = command(["docker", "volume", "ls", "--format", "{{.Name}}"]).splitlines()
        if any(name.startswith(PROJECT + "_") for name in existing_vols):
            raise RuntimeError(f"{PROJECT} volumes already exist; refusing to reuse them")
        if command([*COMPOSE, "ps", "-q", "--all"]).strip():
            raise RuntimeError(f"{PROJECT} already has containers")

        env = dict(os.environ)
        env.update({"GAMESTREAM_VOTERS": "1@broker1:9093,2@broker2:9093,3@broker3:9093",
                    "GAMESTREAM_RF": "3", "GAMESTREAM_MIN_ISR": "2"})
        command([*COMPOSE, "--profile", "full", "up", "-d", "--no-build",
                "--pull", "never", "broker1", "broker2", "broker3"], env=env, timeout=120)
        started = True
        wait_ready()
        report["free_kib_at_brokers_ready"] = free_kib()

        admin = AdminClient({"bootstrap.servers": BROKERS})
        future = admin.create_topics([NewTopic(
            TOPIC, num_partitions=6, replication_factor=3,
            config={"min.insync.replicas": "2"})])[TOPIC]
        future.result(30)

        b1 = broker1_container()
        cycles = []
        acknowledged_all: set[str] = set()
        for cycle_index in range(1, CYCLES + 1):
            if free_kib() < ABORT_FREE_KIB:
                report["aborted_low_disk"] = True
                break
            before_text, before_epoch = quorum_describe(b1)
            stop_event = threading.Event()
            samples: list[dict] = []
            command([*COMPOSE, "stop", "broker3"], timeout=60)
            sampler = threading.Thread(target=sample_partitions, args=(admin, stop_event, samples))
            sampler.start()
            time.sleep(5)
            log_path = args.raw_dir / f"cycle{cycle_index}_client_debug.log"
            result = send(f"cycle{cycle_index}-one-down", 100, log_path)
            stop_event.set()
            sampler.join(timeout=5)
            after_text, after_epoch = quorum_describe(b1)
            acknowledged_all.update(result["keys"])
            cycles.append({
                "cycle": cycle_index,
                "quorum_before": {"epoch": before_epoch, "raw_tail": before_text[-500:]},
                "quorum_after": {"epoch": after_epoch, "raw_tail": after_text[-500:]},
                "controller_epoch_changed": before_epoch != after_epoch,
                "partition_samples_count": len(samples),
                "partition_samples": samples,
                "send_result": {key: value for key, value in result.items() if key != "keys"},
                "acknowledged_keys": len(result["keys"]),
            })
            print(json.dumps({"cycle": cycle_index, "acknowledged": result["acknowledged"],
                              "timed_out": result["timed_out"]}))
        report["cycles"] = cycles
        report["cycles_run"] = len(cycles)
        report["cycles_with_timeout"] = sum(1 for c in cycles if c["send_result"]["timed_out"])

        offsets_exists_before = "__consumer_offsets" in admin.list_topics(timeout=10).topics
        report["consumer_offsets_exists_before_readback"] = offsets_exists_before

        command([*COMPOSE, "start", "broker2", "broker3"], timeout=60)
        time.sleep(8)
        readback = read_keys(len(acknowledged_all))
        report["readback"] = readback
        report["acknowledged_unique_across_cycles"] = len(acknowledged_all)
        report["missing_acknowledged_keys"] = sorted(
            acknowledged_all - set(readback["unique_keys"]))

        offsets_exists_after = "__consumer_offsets" in admin.list_topics(timeout=10).topics
        report["consumer_offsets_exists_after_readback"] = offsets_exists_after

        # Broker stdout for the whole phase, captured before containers are removed.
        for broker in ("broker1", "broker2", "broker3"):
            try:
                logs = command([*COMPOSE, "logs", "--no-color", "--timestamps", broker], timeout=60)
            except subprocess.CalledProcessError as error:
                logs = f"ERROR capturing logs: {error.stderr}"
            (args.raw_dir / f"{broker}_stdout.log").write_text(logs)
        report["status"] = "completed"
    except Exception as error:
        report["status"] = "error"
        report["error"] = f"{type(error).__name__}: {error}"
        report["traceback"] = traceback.format_exc(limit=5)
    finally:
        if started:
            stopped = subprocess.run([*COMPOSE, "--profile", "full", "down"], cwd=ROOT,
                                     capture_output=True, text=True, timeout=90)
            report["compose_down_exit_code"] = stopped.returncode
            report["own_containers_stopped"] = not command([*COMPOSE, "ps", "-q", "--all"]).strip()
        report["free_kib_after"] = free_kib()

    # Post-hoc, read-only decode of the fresh volumes' retained metadata log for
    # __consumer_offsets and the probe topic's creation state, same method as phase 1.
    try:
        metadata_text = decode_metadata(f"{PROJECT}_broker1_data")
        (args.raw_dir / "trace_metadata_dump.txt").write_text(metadata_text)
        records, epochs = parse_metadata(metadata_text)
        ids = topic_ids(records)
        report["metadata_log_leader_epoch_changes"] = epochs
        report["metadata_dump_sha256"] = hashlib.sha256(metadata_text.encode()).hexdigest()
        report["probe_topic_creation"] = partition_trace(records, ids.get(TOPIC, ""))
        report["consumer_offsets_creation"] = partition_trace(
            records, ids.get("__consumer_offsets", ""))
    except Exception as error:
        report["metadata_decode_error"] = str(error)

    report["raw_dump_dir"] = str(args.raw_dir)
    report["volumes_retained"] = [name for name in command(
        ["docker", "volume", "ls", "--format", "{{.Name}}"]).splitlines()
        if name.startswith(PROJECT + "_")]
    EVIDENCE.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"status": "completed", "cycles_run": report.get("cycles_run"),
                      "cycles_with_timeout": report.get("cycles_with_timeout"),
                      "readback": report.get("readback"),
                      "evidence": str(EVIDENCE)}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
