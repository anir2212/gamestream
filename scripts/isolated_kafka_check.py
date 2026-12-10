#!/usr/bin/env python3
"""Run the frozen three-broker check in a fresh disposable Compose project."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import socket
import subprocess
import time
import traceback
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "gamestream-isolated-20261209"
TOPIC = "availability_probe_20261209"
PROTOCOL = ROOT / "docs/ISOLATED_KAFKA_PROTOCOL.md"
EVIDENCE = ROOT / "bench/isolated_kafka_2026-12-09_first.json"
SCORE = Path("/private/tmp/gamestream-isolated-kafka-score-2026-12-09.json")
COMPOSE = ["docker", "compose", "-p", PROJECT, "-f", str(ROOT / "compose/compose.yaml")]
MIN_FREE_KIB = 20 * 1024 * 1024
MIN_DOCKER_BYTES = 8 * 1024**3
READY_MODE = False


def configure_ready_mode() -> None:
    global PROJECT, TOPIC, PROTOCOL, EVIDENCE, SCORE, COMPOSE, READY_MODE
    PROJECT = "gamestream-isolated-ready-20261209"
    TOPIC = "availability_probe_ready_20261209"
    PROTOCOL = ROOT / "docs/ISOLATED_KAFKA_READY_PROTOCOL.md"
    EVIDENCE = ROOT / "bench/isolated_kafka_2026-12-09_ready.json"
    SCORE = Path("/private/tmp/gamestream-isolated-kafka-score-ready-2026-12-09.json")
    COMPOSE = ["docker", "compose", "-p", PROJECT, "-f", str(ROOT / "compose/compose.yaml")]
    READY_MODE = True


def configure_repeat_mode() -> None:
    global PROJECT, TOPIC, PROTOCOL, EVIDENCE, SCORE, COMPOSE, READY_MODE
    PROJECT = "gamestream-isolated-repeat-20261209"
    TOPIC = "availability_probe_repeat_20261209"
    PROTOCOL = ROOT / "docs/ISOLATED_KAFKA_REPEAT_PROTOCOL.md"
    EVIDENCE = ROOT / "bench/isolated_kafka_2026-12-09_repeat.json"
    SCORE = Path("/private/tmp/gamestream-isolated-kafka-score-repeat-2026-12-09.json")
    COMPOSE = ["docker", "compose", "-p", PROJECT, "-f", str(ROOT / "compose/compose.yaml")]
    READY_MODE = False


class InvalidRun(RuntimeError):
    """Preflight or setup was invalid before scoring."""


def command(args: list[str], *, env=None, timeout=90) -> str:
    return subprocess.run(args, cwd=ROOT, env=env, check=True, capture_output=True,
                          text=True, timeout=timeout).stdout


def free_kib() -> int:
    return int(command(["df", "-k", str(ROOT)]).splitlines()[-1].split()[3])


def free_port(port: int) -> bool:
    with socket.socket() as sock:
        try:
            sock.bind(("127.0.0.1", port))
            return True
        except OSError:
            return False


def preflight() -> list[str]:
    problems = []
    if EVIDENCE.exists() or SCORE.exists():
        problems.append("evidence or score path already exists")
    if free_kib() < MIN_FREE_KIB:
        problems.append("less than 20 GiB free before startup")
    for port in (19092, 29092, 39092):
        if not free_port(port):
            problems.append(f"loopback port {port} unavailable")
    image = subprocess.run(["docker", "image", "inspect", "apache/kafka:3.9.1"],
                           capture_output=True)
    if image.returncode:
        problems.append("cached apache/kafka:3.9.1 image missing")
    try:
        memory = int(command(["docker", "info", "--format", "{{.MemTotal}}"]).strip())
        if memory < MIN_DOCKER_BYTES:
            problems.append("Docker memory below 8 GiB")
    except Exception as error:
        problems.append(f"Docker info unavailable: {error}")
    if command([*COMPOSE, "ps", "-q", "--all"]).strip():
        problems.append("isolated project already has containers")
    volumes = command(["docker", "volume", "ls", "--format", "{{.Name}}"]).splitlines()
    if any(name.startswith(PROJECT + "_") for name in volumes):
        problems.append("isolated project volumes already exist")
    return problems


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
    raise InvalidRun("three Kafka brokers did not become ready in 90 seconds")


def run() -> int:
    report = {
        "date_sgt": datetime.now(ZoneInfo("Asia/Singapore")).isoformat(),
        "protocol": str(PROTOCOL.relative_to(ROOT)),
        "protocol_sha256": hashlib.sha256(PROTOCOL.read_bytes()).hexdigest(),
        "commit_before_run": command(["git", "rev-parse", "HEAD"]).strip(),
        "project": PROJECT, "topic": TOPIC,
        "ready_mode": READY_MODE,
        "image": "apache/kafka:3.9.1", "status": "invalid", "problems": [],
    }
    report["free_kib_before"] = free_kib()
    problems = preflight()
    if problems:
        report["problems"] = problems
        EVIDENCE.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps({"status": "invalid", "problems": problems}))
        return 2

    env = os.environ.copy()
    env.update({"GAMESTREAM_VOTERS": "1@broker1:9093,2@broker2:9093,3@broker3:9093",
                "GAMESTREAM_RF": "3", "GAMESTREAM_MIN_ISR": "2"})
    started = False
    scoring = False
    try:
        report["docker_memory_bytes"] = int(command(
            ["docker", "info", "--format", "{{.MemTotal}}"]).strip())
        report["image_id"] = command(
            ["docker", "image", "inspect", "apache/kafka:3.9.1", "--format", "{{.Id}}"]).strip()
        started = True
        command([*COMPOSE, "--profile", "full", "up", "-d", "--no-build",
                 "--pull", "never", "broker1", "broker2", "broker3"], env=env, timeout=120)
        wait_ready()
        report["brokers_ready"] = 3
        scoring = True
        score_args = [str(ROOT / ".venv/bin/python"), "bench/kafka_faults.py",
                      "--project", PROJECT, "--topic", TOPIC, "--output", str(SCORE),
                      "--require-new-topic"]
        if READY_MODE:
            score_args.append("--wait-for-one-down")
        command(score_args, env=env, timeout=180)
        scored = json.loads(SCORE.read_text())
        report["score"] = scored
        passed = (scored["healthy"]["acknowledged"] == 100 and
                  scored["one_broker_stopped"]["acknowledged"] == 100 and
                  scored["two_brokers_stopped"]["acknowledged"] == 0 and
                  scored["acknowledged_unique"] == 200 and
                  scored["consumed_unique"] == 200 and
                  not scored["missing_acknowledged_keys"])
        if READY_MODE:
            passed &= bool(scored["one_down_readiness"] and
                           scored["one_down_readiness"]["ready"])
        report["status"] = "passed" if passed else "failed"
        if not passed:
            report["problems"].append("one or more frozen acknowledgement criteria missed")
    except Exception as error:
        report["status"] = "failed" if scoring else "invalid"
        report["problems"].append(f"{type(error).__name__}: {error}")
        report["traceback"] = traceback.format_exc(limit=3)
        if SCORE.exists():
            report["score"] = json.loads(SCORE.read_text())
    finally:
        if started:
            stopped = subprocess.run([*COMPOSE, "--profile", "full", "down"], cwd=ROOT,
                                     env=env, capture_output=True, text=True, timeout=90)
            report["compose_down_exit_code"] = stopped.returncode
            if stopped.returncode:
                report["problems"].append("isolated Compose project did not stop cleanly")
                report["status"] = "failed"
        report["free_kib_after"] = free_kib()
        report["volumes_preserved"] = [name for name in command(
            ["docker", "volume", "ls", "--format", "{{.Name}}"]).splitlines()
            if name.startswith(PROJECT + "_")]
        report["own_containers_stopped"] = not command([*COMPOSE, "ps", "-q", "--all"]).strip()
        if not report["own_containers_stopped"]:
            report["status"] = "failed"
            report["problems"].append("isolated containers remain")
        if SCORE.exists():
            SCORE.unlink()
        EVIDENCE.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps({"status": report["status"], "problems": report["problems"],
                          "evidence": str(EVIDENCE)}))
    return {"passed": 0, "failed": 1, "invalid": 2}[report["status"]]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("first", "ready", "repeat"), default="first")
    args = parser.parse_args()
    if args.mode == "ready":
        configure_ready_mode()
    elif args.mode == "repeat":
        configure_repeat_mode()
    raise SystemExit(run())
