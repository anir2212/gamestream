#!/usr/bin/env python3
"""Unscored group/direct read diagnostic on retained 9 December Kafka volumes."""

from __future__ import annotations

import hashlib
import json
import os
import socket
import subprocess
import time
import uuid
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition
from confluent_kafka.admin import AdminClient

ROOT = Path(__file__).resolve().parents[1]
PROTOCOL = ROOT / "docs/RETAINED_GROUP_DIAGNOSTIC_PROTOCOL.md"
SCORED = ROOT / "bench/isolated_kafka_2026-12-09_repeat.json"
EVIDENCE = ROOT / "bench/retained_group_diagnostic_2026-12-10.json"
PROJECT = "gamestream-isolated-repeat-20261209"
TOPIC = "availability_probe_repeat_20261209"
BROKERS = "127.0.0.1:19092,127.0.0.1:29092,127.0.0.1:39092"
COMPOSE = ["docker", "compose", "-p", PROJECT, "-f", str(ROOT / "compose/compose.yaml")]
MIN_FREE_KIB = 20 * 1024 * 1024


def command(args: list[str], *, env=None, timeout=90) -> str:
    done = subprocess.run(args, cwd=ROOT, env=env, capture_output=True,
                          text=True, timeout=timeout)
    if done.returncode:
        raise RuntimeError(f"{args[0]} exited {done.returncode}: {done.stderr[-400:]}")
    return done.stdout


def free_kib() -> int:
    return int(command(["df", "-k", str(ROOT)]).splitlines()[-1].split()[3])


def port_free(port: int) -> bool:
    with socket.socket() as sock:
        try:
            sock.bind(("127.0.0.1", port))
            return True
        except OSError:
            return False


def preflight() -> list[str]:
    issues = []
    if EVIDENCE.exists() or not PROTOCOL.is_file() or not SCORED.is_file():
        issues.append("evidence exists or protocol/scored JSON missing")
    if free_kib() < MIN_FREE_KIB:
        issues.append("less than 20 GiB host free before container startup")
    for port in (19092, 29092, 39092):
        if not port_free(port):
            issues.append(f"broker port {port} in use")
    try:
        if int(command(["docker", "info", "--format", "{{.MemTotal}}"]).strip()) < 8 * 1024**3:
            issues.append("Docker memory below 8 GiB")
        command(["docker", "image", "inspect", "apache/kafka:3.9.1"])
        if command([*COMPOSE, "ps", "-q", "--all"]).strip():
            issues.append("repeat project already has containers")
        volumes = command(["docker", "volume", "ls", "--format", "{{.Name}}"]).splitlines()
        for broker in (1, 2, 3):
            if f"{PROJECT}_broker{broker}_data" not in volumes:
                issues.append(f"retained broker{broker} volume missing")
    except Exception as error:
        issues.append(f"Docker preflight failed: {error}")
    return issues


def ready_brokers() -> list[str]:
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        names = command([*COMPOSE, "ps", "-q", "broker1", "broker2", "broker3"]).splitlines()
        if len(names) == 3:
            good = True
            for name in names:
                done = subprocess.run(["docker", "exec", name,
                                       "/opt/kafka/bin/kafka-topics.sh",
                                       "--bootstrap-server", "localhost:9092", "--list"],
                                      capture_output=True, timeout=15)
                good &= done.returncode == 0
            if good:
                return names
        time.sleep(2)
    raise RuntimeError("three retained brokers did not answer topic list in 90 seconds")


def read_group(expected: set[str]) -> dict:
    started = time.monotonic()
    assigned_at = None
    assigned_count = 0
    errors = []
    keys = set()
    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": f"gamestream-retained-diagnostic-{uuid.uuid4()}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "log_level": 3,
    })

    def on_assign(_consumer, partitions):
        nonlocal assigned_at, assigned_count
        assigned_at = round(time.monotonic() - started, 3)
        assigned_count = len(partitions)

    try:
        consumer.subscribe([TOPIC], on_assign=on_assign)
        deadline = started + 45
        while time.monotonic() < deadline and len(keys) < len(expected):
            message = consumer.poll(0.5)
            if message is None:
                continue
            if message.error():
                errors.append(str(message.error()))
                continue
            keys.add(message.key().decode())
    finally:
        consumer.close()
    return {"assigned_after_seconds": assigned_at,
            "assigned_partitions": assigned_count,
            "unique_keys": len(keys),
            "missing_acknowledged_keys": sorted(expected - keys),
            "unexpected_keys": sorted(keys - expected),
            "errors": errors[:10],
            "elapsed_seconds": round(time.monotonic() - started, 3)}


def read_direct(expected: set[str]) -> dict:
    started = time.monotonic()
    errors = []
    keys = set()
    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": f"gamestream-retained-direct-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "log_level": 3,
    })
    try:
        consumer.assign([TopicPartition(TOPIC, index, OFFSET_BEGINNING)
                         for index in range(6)])
        deadline = started + 30
        while time.monotonic() < deadline and len(keys) < len(expected):
            message = consumer.poll(0.5)
            if message is None:
                continue
            if message.error():
                errors.append(str(message.error()))
                continue
            keys.add(message.key().decode())
    finally:
        consumer.close()
    return {"assigned_partitions": 6,
            "unique_keys": len(keys),
            "missing_acknowledged_keys": sorted(expected - keys),
            "unexpected_keys": sorted(keys - expected),
            "errors": errors[:10],
            "elapsed_seconds": round(time.monotonic() - started, 3)}


def main() -> int:
    scored = json.loads(SCORED.read_text())["score"]
    expected = set(scored["healthy"]["keys"] +
                   scored["one_broker_stopped"]["keys"])
    report = {
        "date_sgt": datetime.now(ZoneInfo("Asia/Singapore")).isoformat(),
        "scope": "unscored post-failure retained-volume diagnostic",
        "protocol": str(PROTOCOL.relative_to(ROOT)),
        "protocol_sha256": hashlib.sha256(PROTOCOL.read_bytes()).hexdigest(),
        "commit_before_run": command(["git", "rev-parse", "HEAD"]).strip(),
        "project": PROJECT, "topic": TOPIC,
        "expected_acknowledged": len(expected),
        "free_kib_before": free_kib(),
        "status": "invalid", "problems": [],
    }
    problems = preflight()
    if len(expected) != 200:
        problems.append("prior scored JSON does not contain exactly 200 acknowledged keys")
    if problems:
        report["problems"] = problems
        EVIDENCE.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps({"status": "invalid", "problems": problems}))
        return 2

    env = os.environ.copy()
    env.update({"GAMESTREAM_VOTERS": "1@broker1:9093,2@broker2:9093,3@broker3:9093",
                "GAMESTREAM_RF": "3", "GAMESTREAM_MIN_ISR": "2"})
    started = False
    try:
        report["docker_memory_bytes"] = int(command(
            ["docker", "info", "--format", "{{.MemTotal}}"]).strip())
        report["image_id"] = command(
            ["docker", "image", "inspect", "apache/kafka:3.9.1",
             "--format", "{{.Id}}"]).strip()
        started = True
        command([*COMPOSE, "--profile", "full", "up", "-d", "--no-build",
                 "--pull", "never", "broker1", "broker2", "broker3"], env=env,
                timeout=120)
        ready_brokers()
        admin = AdminClient({"bootstrap.servers": BROKERS})
        topic = admin.list_topics(topic=TOPIC, timeout=15).topics[TOPIC]
        partitions = topic.partitions
        if topic.error or len(partitions) != 6:
            raise RuntimeError("retained topic does not have six readable partitions")
        report["partitions"] = [
            {"partition": index, "leader": part.leader, "isr": sorted(part.isrs)}
            for index, part in sorted(partitions.items())]
        report["group_read"] = read_group(expected)
        report["direct_read"] = read_direct(expected)
        report["status"] = "observed"
    except Exception as error:
        report["problems"].append(f"{type(error).__name__}: {error}")
    finally:
        if started:
            try:
                command([*COMPOSE, "down"], env=env, timeout=120)
                report["compose_down_exit_code"] = 0
            except Exception as error:
                report["compose_down_error"] = str(error)
        report["free_kib_after"] = free_kib()
        EVIDENCE.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps({key: report.get(key) for key in
                          ("status", "problems", "expected_acknowledged",
                           "group_read", "direct_read", "compose_down_exit_code")}))
    return 0 if report["status"] == "observed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
