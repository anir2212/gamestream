# Broker/client trace study of two failed Kafka runs (10 December 2026)

This is an **unscored diagnostic trace study**, labelled unscored everywhere it
appears. It produces no scored result and cannot change one. The two failed
9 December scored runs stay failed:

- **Failure A**, first scored run (`bench/isolated_kafka_2026-12-09_first.json`,
  protocol `docs/ISOLATED_KAFKA_PROTOCOL.md`): 100/100 healthy acknowledgements,
  then 0/100 with broker 3 stopped and 0/10 with brokers 2 and 3 stopped. All
  one-down errors were local `_MSG_TIMED_OUT` and the send took 8.065 s, equal
  to `delivery.timeout.ms`.
- **Failure B**, third no-poll repeat run
  (`bench/isolated_kafka_2026-12-09_repeat.json`, protocol
  `docs/ISOLATED_KAFKA_REPEAT_PROTOCOL.md`): 100/100 healthy and 100/100 one-down
  acknowledgements, 0/10 two-down, then the immediate fresh-consumer-group
  readback found 0 of the 200 acknowledged keys before its 45-second deadline.

Explaining either failure does **not** retroactively convert it into a pass, and
the separately declared 9 December readiness follow-up and the 10 December
unscored retained-volume read (200/200 keys) are not generalised by this study.

## Who chose this and what they had already seen

The author of this protocol is the agent running the 10 December continuation.
Before freezing it the author had read `README.md`, `RESULTS.md`,
`PROJECT_LOG.md`, `docs/DISTRIBUTED_SYSTEMS.md`, `docs/LEARNING_GUIDE.md`, all
four earlier frozen protocols, `bench/kafka_faults.py`,
`scripts/isolated_kafka_check.py`, `compose/compose.yaml` and the four saved
evidence JSON files for the three scored runs and the retained-volume
diagnostic. The author therefore already knew both failures, both later passing
reads, and the client settings (`acks=all`, `enable.idempotence=true`,
`delivery.timeout.ms=8000`, `request.timeout.ms=5000`, `retries=1000`,
`log_level=3` with no librdkafka `debug`, a **new** `Producer` per send step, and
a fresh random consumer group with a 45-second deadline).

Before freezing, the author also took three availability checks whose results
are declared here and which are **not** measurements entering any verdict:
`docker inspect` shows all three `gamestream-isolated-repeat-20261209`
containers were created at 2026-12-10T09:39:45Z, so the 9 December broker
*stdout* logs no longer exist and `docker logs` covers only the 10 December
restart; `kafka-dump-log.sh`, `kafka-metadata-shell.sh` and
`kafka-metadata-quorum.sh` are present in the cached image; and the current tail
of the broker 1 container log shows a controller raft election at
2026-12-10T12:51:45Z entering candidate state at **epoch 47** with
`fetchTimeoutMs=2000`, after about three idle hours. That last observation is
what motivates hypothesis H1 below and is disclosed for exactly that reason.

## What will be captured, and from where

Nothing is published, pushed or sent anywhere. No topic is created or written in
phase 1 and no existing volume is modified: every retained volume is mounted
read-only.

**Phase 1 — retained-volume forensics (both failed clusters).** For each of the
six retained broker volumes `gamestream-isolated-20261209_broker{1,2,3}_data`
(Failure A) and `gamestream-isolated-repeat-20261209_broker{1,2,3}_data`
(Failure B), capture with `kafka-dump-log.sh`:

1. the cluster metadata log `__cluster_metadata-0`, decoded with
   `--cluster-metadata-decoder`, keeping every record with its append timestamp:
   `RegisterBrokerRecord`, `BrokerRegistrationChangeRecord`,
   `UnfenceBrokerRecord`/`FenceBrokerRecord`, `TopicRecord`,
   `PartitionRecord`, `PartitionChangeRecord` and every leader-change/epoch
   control batch;
2. every data segment of the probe topic's six partitions, keeping each record's
   `CreateTime`, key and offset.

Phase 1 reads the first cluster through a throwaway `--rm` container that runs
only the dump tool, never a broker. The repeat cluster's brokers are already
running from the 10 December diagnostic; its `docker logs` output and its live
`kafka-metadata-quorum.sh --describe` output are saved first, before anything
else touches that project.

**Phase 2 — instrumented reproduction (conditional).** Phase 2 runs only if, at
the moment phase 1 finishes, `df -h /` reports at least **12 GiB** free and at
least **60 minutes** remain before 23:45 SGT. If either gate fails, phase 2 is
skipped and recorded as skipped with the measured reason; this is not a failure
of the study. Phase 2 uses a new Compose project
`gamestream-trace-20261210` with fresh volumes, the cached `apache/kafka:3.9.1`
image only, the same voters, RF 3, minimum ISR 2 and six partitions, and a new
topic `trace_probe_20261210`. It repeats **5 cycles** of exactly the committed
one-down step — stop broker 3, wait five seconds, send 100 keyed records with
the identical client settings — and then, once, the restart-and-fresh-group
readback step, with these additions and no other change:

- librdkafka `debug=broker,msg,metadata,protocol,cgrp` captured to a per-cycle
  client log file;
- partition leader/ISR metadata sampled through the host admin client every
  250 ms from the moment broker 3 is stopped until the send ends;
- `kafka-metadata-quorum.sh --describe` and the controller epoch recorded before
  and after each cycle;
- broker stdout captured for the whole phase;
- whether `__consumer_offsets` exists, and its creation record, checked before
  and after the readback.

Phase 2 aborts immediately, keeping whatever it has, if free disk reaches
**9 GiB**, and never deletes anything to make room. Its brokers are stopped with
`docker compose down` **without `-v`**.

## Hypotheses and what each predicts

- **H1 — controller/metadata unavailability.** The combined KRaft
  broker/controller quorum on this laptop re-elects often (2-second raft fetch
  timeout under host load). Stopping broker 3 removes one of three voters, so the
  partition leader and ISR changes must be committed by a quorum that may be
  mid-election. *Predicts for A:* in the first cluster's metadata log, the
  `PartitionChangeRecord`s moving leadership off node 3 are missing, or
  timestamped at or after the end of the one-down produce window, and/or
  controller leader-change records fall inside that window. *Predicts for B:* the
  readback window contains an election or an uncommitted metadata gap.
- **H2 — group-coordinator bootstrap.** Failure B's fresh group needs
  `__consumer_offsets`, which did not exist yet and must be created with
  `offsets.topic.replication.factor=3` and the broker default
  `min.insync.replicas=2`, 8 seconds after brokers 2 and 3 were restarted and
  while they may still be fenced. *Predicts:* the repeat cluster's metadata log
  contains **no** `__consumer_offsets` `TopicRecord` with a 9 December timestamp,
  and the first one is timestamped during the 10 December diagnostic.
- **H3 — broker-side durability loss.** *Predicts:* acknowledged keys missing
  from the retained segments. Already improbable after the 10 December read.
- **H4 — client-side only.** The host producer never put the records on the wire
  (for example an idempotent producer blocked in `InitProducerId`), independent of
  broker state. *Predicts:* leaders in {1,2} committed well before and throughout
  the produce window, no broker-side rejection, and no records appended in that
  window. H4 can be **narrowed but not confirmed** from retained evidence,
  because the 9 December client ran with `log_level=3` and no librdkafka `debug`,
  so no client trace of either failure exists; phase 2 is the only way to observe
  the client side, and it observes a *new* occurrence, not the failed runs.

## Decision rule, fixed before any capture

The window boundaries used below are derived from saved data only — the retained
segments' record `CreateTime` values and the saved JSON step durations — never
from an estimate made after seeing the metadata log.

- **A: mechanism demonstrated** only if the leadership transition off node 3,
  or a controller election preventing it, is timestamped at or after the start
  of the one-down produce window and no partition had a committed leader in
  {1,2} for the whole window.
- **A: mechanism excluded for H1** if every one of the six partitions had a
  committed leader in {1,2} and ISR of at least two, timestamped before the
  window starts and unchanged through it. In that case A is reported as
  **narrowed to H4** with H1 and H3 ruled out by this evidence, and explicitly
  **not** demonstrated.
- **B: mechanism demonstrated** only if the repeat cluster's metadata log has no
  9 December `__consumer_offsets` `TopicRecord` and the earliest one is
  timestamped after the 9 December readback deadline.
- **B: mechanism excluded for H2** if a 9 December `__consumer_offsets`
  `TopicRecord` exists with all its partitions led before the readback deadline.
- **H3 is excluded** if all 200 acknowledged keys from Failure B's JSON appear in
  the retained segments of the repeat cluster.
- Phase 2, if it runs, is **corroboration only**. Reproducing a one-down timeout
  supports the demonstrated mechanism; not reproducing one in 5 cycles is
  recorded as "not reproduced in 5 cycles", which is **not** evidence that the
  failure did not happen and does not weaken Failure A.
- Any outcome not matching a "demonstrated" clause above is reported as
  **cause not established**, naming what was ruled out and what evidence would
  settle it. That outcome is an acceptable result of this study.

Evidence goes to `bench/broker_trace_forensic_2026-12-10.json` and, if phase 2
runs, `bench/broker_trace_repro_2026-12-10.json`, each carrying this protocol's
SHA-256, the source commit, the image ID, free disk and the raw captured files'
paths. Decoded logs are large and stay in the project's ignored scratch area;
the JSON records their sizes and digests. The data in all of these runs is
synthetic, authored keys on a laptop: nothing here is a production, capacity or
durability claim, and this study says nothing about the schema registry, Avro,
Spark, Iceberg, ClickHouse, Airflow, Superset or multi-day operation. No
reviewer, approval or permission is claimed for any of it.
