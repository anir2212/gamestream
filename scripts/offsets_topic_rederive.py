#!/usr/bin/env python3
"""Re-derive every ``__consumer_offsets`` partition's creation state, read-only.

The phase-1 capture of ``docs/BROKER_TRACE_PROTOCOL.md`` committed only
partitions 0-2 of each cluster's ``__consumer_offsets`` topic to
``bench/broker_trace_forensic_2026-12-10.json``, while ``RESULTS.md`` and
``docs/DISTRIBUTED_SYSTEMS.md`` describe all 50. This re-reads the *same*
retained dump bytes that phase 1 decoded, verifies them against the SHA-256
already recorded in that evidence, and writes the full 50-partition summary to
``bench/offsets_topic_partitions_2026-12-10.json``.

This starts no broker, touches no volume and reads no cluster. It is a
re-derivation from captured bytes, not a new run, so it produces no scored
result and cannot change one: both 9 December scored runs stay failed, and the
trace study stays unscored. ``scripts/broker_trace_study.py`` and the frozen
protocol are left exactly as they were committed.
"""

from __future__ import annotations

import argparse
import collections
import hashlib
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from broker_trace_study import (  # noqa: E402  (shared parser, reused verbatim)
    CLUSTERS,
    parse_metadata,
    partition_trace,
    topic_ids,
)

ROOT = Path(__file__).resolve().parents[1]
SOURCE_EVIDENCE = ROOT / "bench/broker_trace_forensic_2026-12-10.json"
EVIDENCE = ROOT / "bench/offsets_topic_partitions_2026-12-10.json"
OFFSETS_TOPIC = "__consumer_offsets"


def summarise(rows: list[dict]) -> dict:
    """Creation state per partition: the first record seen for each partition."""
    first_seen: dict[int, dict] = {}
    for row in rows:
        if row["kind"] != "PARTITION_RECORD":
            continue
        if row["partition"] not in first_seen:
            first_seen[row["partition"]] = row
    creation = [first_seen[key] for key in sorted(first_seen)]
    isr_sizes = collections.Counter(len(row["isr"]) for row in creation)
    isr_sets = collections.Counter(tuple(sorted(row["isr"])) for row in creation)
    leaders = collections.Counter(row["leader"] for row in creation)
    stamps = sorted({row["at_sgt"] for row in creation})
    return {
        "partitions_at_creation": len(creation),
        "created_at_sgt": stamps[0] if len(stamps) == 1 else stamps,
        "isr_size_histogram": {str(size): count for size, count in sorted(isr_sizes.items())},
        "distinct_isr_sets": {",".join(map(str, isr)): count
                              for isr, count in sorted(isr_sets.items())},
        "leader_distribution": {str(leader): count
                                for leader, count in sorted(leaders.items())},
        "min_insync_replicas_expected": 2,
        "partitions_below_min_insync": sum(
            count for size, count in isr_sizes.items() if size < 2),
        "per_partition": creation,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", required=True,
                        help="directory holding the retained phase-1 dumps")
    args = parser.parse_args()

    raw = Path(args.raw_dir)
    source = json.loads(SOURCE_EVIDENCE.read_text())
    out: dict = {
        "date_sgt": "2026-12-11",
        "study": "unscored broker/client trace study",
        "scored": False,
        "kind": "read-only re-derivation from the retained phase-1 dumps",
        "starts_broker": False,
        "source_evidence": SOURCE_EVIDENCE.relative_to(ROOT).as_posix(),
        "protocol": source["protocol"],
        "protocol_sha256": source["protocol_sha256"],
        "note": (
            "Re-reads the same dump bytes phase 1 decoded, verified by the SHA-256 recorded "
            "there, to carry all 50 __consumer_offsets partitions into committed evidence. "
            "The 9 December scored failures A and B remain failed and are not reconsidered."
        ),
        "clusters": {},
    }

    for name, spec in CLUSTERS.items():
        dump = raw / f"{name}_metadata_dump.txt"
        if not dump.exists():
            print(f"missing retained dump: {dump}", file=sys.stderr)
            return 1
        data = dump.read_bytes()
        digest = hashlib.sha256(data).hexdigest()
        expected = source["clusters"][name]["metadata_dump"]["sha256"]
        if digest != expected:
            print(f"{name}: dump sha256 {digest} does not match committed {expected}",
                  file=sys.stderr)
            return 1

        records, _ = parse_metadata(data.decode(errors="replace"))
        ids = topic_ids(records)
        rows = partition_trace(records, ids.get(OFFSETS_TOPIC, ""))
        out["clusters"][name] = {
            "failure": spec["failure"],
            "project": spec["project"],
            "metadata_dump_sha256": digest,
            "metadata_dump_sha256_matches_committed": True,
            "offsets_topic_id": ids.get(OFFSETS_TOPIC),
            "offsets_topic_creation": summarise(rows),
        }

    EVIDENCE.write_text(json.dumps(out, indent=2) + "\n")
    for name, cluster in out["clusters"].items():
        creation = cluster["offsets_topic_creation"]
        print(f"{name} (failure {cluster['failure']}): "
              f"{creation['partitions_at_creation']} partitions at "
              f"{creation['created_at_sgt']}, "
              f"ISR sets {creation['distinct_isr_sets']}, "
              f"leaders {creation['leader_distribution']}, "
              f"below min.insync {creation['partitions_below_min_insync']}")
    print(f"wrote {EVIDENCE.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
