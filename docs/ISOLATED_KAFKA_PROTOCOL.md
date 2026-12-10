# Isolated three-broker restart check (9 December 2026)

This is a fresh local rerun of the existing three-broker availability scenario,
not a new full-stack or throughput result. Commit this protocol alone before
changing the driver or starting the scored run. The author chose the sequence
after seeing the 16 October result in `RESULTS.md`.

## Setup and invalidity

- Use only the already cached `apache/kafka:3.9.1` image. Start three combined
  KRaft broker/controller nodes with the existing Compose definition under the
  new project `gamestream-isolated-20261209`. Give it fresh named volumes;
  preserve the existing `gamestream-full` project and all unrelated containers.
- Set voters `1@broker1:9093,2@broker2:9093,3@broker3:9093`, replication
  factor 3 and minimum ISR 2. Require loopback ports 19092, 29092 and 39092
  free, Docker memory at least 8 GiB, and at least 20 GiB host free before
  starting. Never pull an image. Record free disk before and after.
- Create a fresh six-partition topic `availability_probe_20261209` with RF3 and
  `min.insync.replicas=2`. An already existing topic, missing dependency,
  unavailable port, or failed cluster readiness invalidates the run before
  scoring. Preserve any failed attempt separately.

## Scored sequence and acceptance

1. Send 100 keyed records with `acks=all` and idempotence enabled while all
   three nodes are up; require 100 acknowledgements.
2. Stop broker 3, wait five seconds, send 100 distinct records; require 100
   acknowledgements. Stop broker 2, wait three seconds, attempt 10 more; require
   zero acknowledgements. Restart both nodes in all cases.
3. Consume from the topic's beginning with a fresh group. Require every one
   of the 200 acknowledged keys exactly once in the consumed key set and no
   missing acknowledged key. Record attempts, acks, errors, timings, topic
   settings, image/version, commit and cleanup in a new evidence JSON file.

Any criterion miss is a failed run, not a reason to alter the sequence. Stop
only this project's containers with `docker compose down` **without `-v`** and
retain its new volumes for inspection. The two-node stop also removes KRaft
controller majority, so failure there cannot be attributed to ISR alone.
This check says nothing about schema registry, Spark, Iceberg, ClickHouse,
Airflow, Superset, multi-day operation or production durability.
