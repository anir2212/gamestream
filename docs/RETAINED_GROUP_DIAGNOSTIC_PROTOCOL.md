# Retained-volume consumer-path diagnostic (10 December 2026)

This is an **unscored, post-failure diagnostic** chosen after the 9 December
no-poll repeat failed immediate fresh-group readback (0/200 within 45 seconds)
and a later restart/direct read found all 200 keys. Commit this protocol before
writing the diagnostic. Preserve the earlier scored failure and its protocol.

Use the retained `gamestream-isolated-repeat-20261209` broker volumes and topic
`availability_probe_repeat_20261209`; do not create a new topic or publish any
record. Require the cached `apache/kafka:3.9.1` image, at least 20 GiB host
free before starting Docker containers, at least 8 GiB Docker memory, free
loopback broker ports and no existing containers for this Compose project.
Other projects' containers and volumes remain untouched. Start only this
project's three brokers with the same voter/RF/minimum-ISR settings. Wait up
to 90 seconds for all three to answer a topic-list command, then inspect six
topic partitions and require their leaders/ISR to be readable.

The prior scored JSON supplies the exact 200 acknowledged keys. First use a
new random consumer group with `auto.offset.reset=earliest`, no auto commit,
subscription to the retained topic, and a **45-second** deadline. Record time
to assignment, assigned partition count, unique keys, missing acknowledged
keys and all consumer errors. Then use explicit assignment of all six
partitions at offset beginning with a **30-second** deadline and record the
same counts and errors. Neither path may write offsets or alter the topic.
Save machine-readable evidence with source commit, protocol hash, image ID,
broker metadata, free disk, both read paths and cleanup. If setup fails,
report invalid; if a read path misses keys, report the observation as such.
Do not relabel the 9 December scored run or infer the cause from one later
cold restart. Stop only this project's brokers with Compose down without
`-v`, retaining their volumes.
