# Post-discrepancy repeat of original Kafka sequence (9 December 2026)

The first isolated run failed 0/100 one-broker acknowledgements. A separate
readiness follow-up passed 100/100, but its metadata poll took only 0.014 s
after the original five-second wait and did not establish a cause. This third
run is chosen after seeing both results. It repeats the **original no-poll
sequence once** on new volumes to check whether the first result recurs; it
is not an independent prospective validation or a root-cause test.

Commit this protocol alone before changing the runner or scoring. Use cached
`apache/kafka:3.9.1` only, a fresh Compose project
`gamestream-isolated-repeat-20261209`, fresh topic
`availability_probe_repeat_20261209`, RF3, minimum ISR2 and six partitions.
The three combined broker/controller nodes use the same voters and loopback
ports as the earlier checks. Require at least 20 GiB host free, 8 GiB Docker
memory, free ports and no existing project containers/volumes. Any failed
preflight is invalid rather than scored.

Use the same committed `bench/kafka_faults.py` sequence and client settings
without `--wait-for-one-down`: 100 keyed writes with all brokers up, stop
broker 3, wait five seconds, send 100 new keys, stop broker 2, wait three
seconds, attempt 10 keys, restart both brokers, wait eight seconds, and read
back all acknowledged keys with a new group. Require 100/100 healthy and
100/100 one-down acknowledgements, zero two-down acknowledgements, exactly
200 unique acknowledged/read-back keys and none missing. Save all counts,
errors, elapsed times, image/commit, free disk and cleanup in a new JSON.
Do not alter timeouts or acceptance after scoring; retain a failure.

Stop only this project's containers with Compose down without `-v`, and
preserve its broker volumes. Stopping two combined nodes also removes
controller majority, so zero acknowledgements there does not isolate ISR.
This Kafka-only result does not verify Avro, the schema registry, downstream
pipeline, continuous operation or production durability.
