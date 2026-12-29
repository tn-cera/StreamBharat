# Kafka inspection

Inside the Kafka container, run the following commands.

```sh
cd /opt/kafka/bin
./kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic ott.player.events
./kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic ott.player.events
./kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic ott.player.events --from-beginning --max-messages 3 --property print.headers=true --property print.key=true --property print.partition=true --property print.offset=true
./kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic ott.player.events --from-beginning --group tour --timeout-ms 10000 >/dev/null
./kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group tour
```

Repeat the consumer calls. An automatically generated group starts fresh with from-beginning. A named group resumes after its committed offset. A consumer that exits before committing can repeat rows. Source headers carry source_system, schema_version and sent_at. A partition has offsets from its low watermark through high watermark minus one.

The local broker after the October 15 drill had six player partitions starting at zero. End offsets in partition order were 75009, 75411, 71429, 78313, 70681 and 70020. See docs/partition_audit.csv and the audit notebook for a key and offset check. Results vary with replay order and prior runs.
