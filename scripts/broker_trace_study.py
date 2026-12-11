#!/usr/bin/env python3
"""Unscored broker/client trace study of the two failed 9 December Kafka runs.

Phase 1 of ``docs/BROKER_TRACE_PROTOCOL.md``: decode the retained KRaft metadata
logs and topic segments of both failed clusters read-only and emit a
machine-readable timeline. This produces no scored result and cannot change one;
both 9 December scored runs stay failed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROTOCOL = ROOT / "docs/BROKER_TRACE_PROTOCOL.md"
EVIDENCE = ROOT / "bench/broker_trace_forensic_2026-12-10.json"
IMAGE = "apache/kafka:3.9.1"
SGT = timezone(timedelta(hours=8))

CLUSTERS = {
    "first": {
        "project": "gamestream-isolated-20261209",
        "topic": "availability_probe_20261209",
        "failure": "A",
        "scored_evidence": "bench/isolated_kafka_2026-12-09_first.json",
    },
    "repeat": {
        "project": "gamestream-isolated-repeat-20261209",
        "topic": "availability_probe_repeat_20261209",
        "failure": "B",
        "scored_evidence": "bench/isolated_kafka_2026-12-09_repeat.json",
    },
}
# Record types kept in the committed timeline extract.
KEEP = {
    "REGISTER_BROKER_RECORD",
    "BROKER_REGISTRATION_CHANGE_RECORD",
    "FENCE_BROKER_RECORD",
    "UNFENCE_BROKER_RECORD",
    "REGISTER_CONTROLLER_RECORD",
    "PRODUCER_IDS_RECORD",
    "TOPIC_RECORD",
}


def sgt(epoch_ms: int) -> str:
    return datetime.fromtimestamp(epoch_ms / 1000, SGT).isoformat(timespec="milliseconds")


def run(args: list[str], timeout: int = 300) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True,
                          timeout=timeout).stdout


def dump_in_volume(volume: str, script: str, timeout: int = 300) -> str:
    """Run a read-only dump inside a throwaway container; never starts a broker."""
    return run(["docker", "run", "--rm", "-v", f"{volume}:/data:ro", IMAGE, "sh", "-c", script],
               timeout=timeout)


def decode_metadata(volume: str) -> str:
    return dump_in_volume(volume, (
        'f=$(ls /data/__cluster_metadata-0/*.log | tr "\\n" "," ); f=${f%,}; '
        '/opt/kafka/bin/kafka-dump-log.sh --cluster-metadata-decoder --files "$f"'
    ))


def decode_topic(volume: str, topic: str) -> str:
    return dump_in_volume(volume, (
        'for p in 0 1 2 3 4 5; do '
        f'd=/data/{topic}-$p; '
        '[ -d "$d" ] || continue; '
        'f=$(ls $d/*.log 2>/dev/null | tr "\\n" "," ); f=${f%,}; '
        '[ -n "$f" ] && echo "### partition $p" && '
        '/opt/kafka/bin/kafka-dump-log.sh --print-data-log --files "$f"; done'
    ))


def parse_metadata(text: str) -> tuple[list[dict], list[dict]]:
    """Return (payload records, metadata-log leader-epoch transitions)."""
    records: list[dict] = []
    epochs: list[dict] = []
    batch_epoch = None
    previous = None
    for line in text.splitlines():
        if line.startswith("baseOffset"):
            header = re.search(
                r"baseOffset: (\d+).*partitionLeaderEpoch: (\d+).*CreateTime: (\d+)", line)
            if header:
                batch_epoch = int(header.group(2))
                if batch_epoch != previous:
                    epochs.append({"at_sgt": sgt(int(header.group(3))),
                                   "base_offset": int(header.group(1)),
                                   "metadata_log_leader_epoch": batch_epoch})
                    previous = batch_epoch
            continue
        head = re.search(r"offset: (\d+) CreateTime: (\d+)", line)
        if not head:
            continue
        offset, epoch_ms = int(head.group(1)), int(head.group(2))
        if "controlType: LEADER_CHANGE" in line:
            records.append({"offset": offset, "epoch_ms": epoch_ms,
                            "type": "RAFT_LEADER_CHANGE", "batch_epoch": batch_epoch, "data": {}})
            continue
        payload = re.search(r"payload: (.*)$", line)
        if not payload:
            continue
        try:
            parsed = json.loads(payload.group(1))
        except json.JSONDecodeError:
            continue
        records.append({"offset": offset, "epoch_ms": epoch_ms, "type": parsed["type"],
                        "batch_epoch": batch_epoch, "data": parsed.get("data", {})})
    return records, epochs


def topic_ids(records: list[dict]) -> dict[str, str]:
    return {record["data"]["name"]: record["data"]["topicId"]
            for record in records if record["type"] == "TOPIC_RECORD"}


def partition_trace(records: list[dict], topic_id: str) -> list[dict]:
    trace = []
    for record in records:
        if record["type"] not in ("PARTITION_RECORD", "PARTITION_CHANGE_RECORD"):
            continue
        data = record["data"]
        if data.get("topicId") != topic_id:
            continue
        trace.append({"at_sgt": sgt(record["epoch_ms"]), "offset": record["offset"],
                      "kind": record["type"], "partition": data.get("partitionId"),
                      "leader": data.get("leader"), "isr": data.get("isr"),
                      "replicas": data.get("replicas")})
    return trace


def event_trace(records: list[dict]) -> list[dict]:
    events = []
    for record in records:
        if record["type"] not in KEEP and record["type"] != "RAFT_LEADER_CHANGE":
            continue
        data = record["data"]
        events.append({"at_sgt": sgt(record["epoch_ms"]), "offset": record["offset"],
                       "type": record["type"],
                       **{key: data[key] for key in
                          ("brokerId", "brokerEpoch", "fenced", "inControlledShutdown",
                           "controllerId", "nextProducerId", "name")
                          if key in data}})
    return events


def topic_keys(text: str) -> dict:
    prefixes: dict[str, int] = {}
    keys = []
    times = []
    for match in re.finditer(r"key: (\S+) payload:", text):
        key = match.group(1)
        keys.append(key)
        prefixes[key.rsplit("-", 1)[0]] = prefixes.get(key.rsplit("-", 1)[0], 0) + 1
    for match in re.finditer(r"\| offset: \d+ CreateTime: (\d{13})", text):
        times.append(int(match.group(1)))
    return {"record_count": len(keys), "unique_keys": len(set(keys)),
            "keys_by_prefix": prefixes,
            "earliest_create_time_sgt": sgt(min(times)) if times else None,
            "latest_create_time_sgt": sgt(max(times)) if times else None,
            "keys": sorted(set(keys))}


def digest(text: str) -> dict:
    raw = text.encode()
    return {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}


def free_kib() -> int:
    return int(run(["df", "-k", str(ROOT)]).splitlines()[-1].split()[3])


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--raw-dir", type=Path, required=True,
                        help="directory for the large decoded dumps (kept out of git)")
    parser.add_argument("--output", type=Path, default=EVIDENCE)
    args = parser.parse_args()
    args.raw_dir.mkdir(parents=True, exist_ok=True)
    if args.output.exists():
        print(f"refusing to overwrite {args.output}")
        return 2

    report: dict = {
        "date_sgt": datetime.now(SGT).isoformat(timespec="seconds"),
        "study": "unscored broker/client trace study",
        "scored": False,
        "protocol": str(PROTOCOL.relative_to(ROOT)),
        "protocol_sha256": hashlib.sha256(PROTOCOL.read_bytes()).hexdigest(),
        "commit_before_run": run(["git", "-C", str(ROOT), "rev-parse", "HEAD"]).strip(),
        "image": IMAGE,
        "image_id": run(["docker", "image", "inspect", IMAGE, "--format", "{{.Id}}"]).strip(),
        "free_kib_before": free_kib(),
        "phase": 1,
        "note": ("Phase 1 reads retained volumes read-only through throwaway containers and "
                 "starts no broker. It explains nothing away: the 9 December scored runs for "
                 "failures A and B remain failed and are not reconsidered here."),
        "clusters": {},
    }

    for name, spec in CLUSTERS.items():
        volume_prefix = f"{spec['project']}_broker"
        metadata_text = decode_metadata(f"{volume_prefix}1_data")
        (args.raw_dir / f"{name}_metadata_dump.txt").write_text(metadata_text)
        records, epochs = parse_metadata(metadata_text)
        ids = topic_ids(records)
        entry = {
            "failure": spec["failure"],
            "project": spec["project"],
            "topic": spec["topic"],
            "scored_evidence": spec["scored_evidence"],
            "metadata_source_volume": f"{volume_prefix}1_data",
            "metadata_dump": digest(metadata_text),
            "metadata_record_count": len(records),
            "metadata_span_sgt": [sgt(records[0]["epoch_ms"]), sgt(records[-1]["epoch_ms"])],
            "metadata_log_leader_epoch_changes": epochs,
            "topic_ids": ids,
            "cluster_events": event_trace(records),
            "probe_partition_trace": partition_trace(records, ids.get(spec["topic"], "")),
            "offsets_topic_initial_partitions": [
                row for row in partition_trace(records, ids.get("__consumer_offsets", ""))
                if row["kind"] == "PARTITION_RECORD" and row["partition"] in (0, 1, 2)
            ],
            "segments_by_broker": {},
        }
        for broker in (1, 2, 3):
            topic_text = decode_topic(f"{volume_prefix}{broker}_data", spec["topic"])
            (args.raw_dir / f"{name}_topic_dump_broker{broker}.txt").write_text(topic_text)
            summary = topic_keys(topic_text)
            entry["segments_by_broker"][f"broker{broker}"] = {
                "dump": digest(topic_text),
                **{key: value for key, value in summary.items() if key != "keys"},
            }
            entry["segments_by_broker"][f"broker{broker}"]["keys"] = summary["keys"]
        report["clusters"][name] = entry

    report["free_kib_after"] = free_kib()
    report["raw_dump_dir"] = str(args.raw_dir)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"output": str(args.output),
                      "clusters": {name: entry["metadata_record_count"]
                                   for name, entry in report["clusters"].items()},
                      "free_kib_after": report["free_kib_after"]}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
