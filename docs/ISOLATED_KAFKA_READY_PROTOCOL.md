# Post-failure Kafka readiness check (9 December 2026)

The first frozen isolated run failed: 100/100 writes were acknowledged with all
three brokers, but 0/100 after broker 3 stopped. An unscored inspection of that
run's retained volumes showed RF3/minimum ISR2 and all six partitions with
brokers 1 and 2 in ISR after broker 3 stopped. The first failure and inspection
remain saved. This follow-up was chosen after seeing them, so it is a diagnostic
follow-up, not an independent replication of the original result.

Commit this protocol alone before changing the driver or starting this scored
run. Use fresh volumes under `gamestream-isolated-ready-20261209` and a fresh
six-partition `availability_probe_ready_20261209` topic, with the same cached
Kafka 3.9.1 image, RF3, minimum ISR2, voters, loopback ports and 20 GiB start
floor as the first protocol. Preserve every other Compose project and volume.

Send 100 keyed records with all three brokers, requiring 100 acknowledgements.
Stop broker 3 and wait the original five seconds. Then poll metadata through
the same host client for at most 30 more seconds until all six partitions have
a leader in {1,2} and ISR exactly {1,2}; record the wait and observed metadata.
If that readiness check fails, this run fails without changing the timeout.
Send 100 new keyed records with the existing 8-second delivery timeout and
require 100 acknowledgements. Stop broker 2, wait three seconds, attempt 10
records and require zero acknowledgements. Always restart the brokers before
readback. Require all 200 acknowledged keys in the consumed key set and none
missing. Preserve one new JSON record with counts, timings, metadata, versions,
commit, disk and cleanup. Any missed criterion fails; do not change it after
scoring. Stop only this project's containers with Compose down without `-v`.

The two-node stop also removes KRaft controller quorum. Even a passing result
is only one synthetic local availability check and says nothing about the
registry, Spark, Iceberg, ClickHouse, Airflow, dashboards or production.
