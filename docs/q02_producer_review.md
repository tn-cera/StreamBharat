# Producer review

Player events, both billing streams and both ad streams use user_id. This keeps one account ordered within a topic and partition, including switches between devices. Search and ratings use profile_id to preserve preference history. Null keys can distribute one history across partitions. A key cannot give ordering across topics. Use event time for business decisions.

| Setting | Effect and trade-off |
|---|---|
| enable.idempotence=true | Broker sequence numbers suppress retry duplicates within the producer session. A duplicate source row, deliberate resend or new replay gets a new sequence. |
| acks=all | Wait for all in-sync replicas. A single-broker lab has no redundancy. Weaker acknowledgements can lose accepted writes. |
| linger.ms=20 | Wait briefly for batches. Smaller waits can increase request count. |
| batch.size=131072 | Limits per-partition batch size in bytes. Small batches typically compress less well. |
| compression.type=lz4 | Trades producer CPU for lower network and disk traffic. |

Use scripts/benchmark.py with a disposable broker and the Python Kafka client. It copies the engine, varies only the settings above and reports elapsed seconds and disk deltas. File allocation and index files can make logical and physical sizes differ.

## Local three-day trial

Each trial sent 40,079 player deliveries for October 1–3 to a fresh six-partition topic on the same KRaft broker. Sizes are summed log segment bytes. One run per configuration includes setup and broker connection time. The first run retried an IPv6 connection. Do not infer a stable speed ranking.

| Linger in ms | Codec | Seconds | Bytes |
|---:|---|---:|---:|
| 0 | none | 3.78 | 17,199,821 |
| 20 | lz4 | 2.48 | 2,778,892 |
| 50 | gzip | 2.30 | 1,332,062 |
