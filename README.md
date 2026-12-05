# Kafka Visibility Replay

An offline .NET 10 CLI that replays one Kafka partition and shows what `read_committed` and `read_uncommitted` receive after each event. It uses the .NET standard library and assumes every append is immediately replicated.

## Run the demo

From the repository root with the .NET 10 SDK installed, run the two logs. They share the same records and differ only in their final transaction marker.

```sh
dotnet run -- examples/commit.jsonl
dotnet run -- examples/abort.jsonl
```

| Event | High watermark | LSO (exclusive) | `read_committed` new offsets | `read_uncommitted` new offsets |
| --- | ---: | ---: | --- | --- |
| Append transactional record at `0` | 1 | 0 | — | `0` |
| Append ordinary record at `1` | 2 | 0 | — | `1` |
| Commit marker at `2` | 3 | 3 | `0, 1` | — |
| Abort marker at `2` in the other log | 3 | 3 | `1` | — |

The **last stable offset (LSO)** is the exclusive end offset for `read_committed`. It stays at `0` while the transaction is open, so the later ordinary record waits too. `read_uncommitted` reads below the high watermark. Both readers skip transaction markers. On abort, `read_committed` also skips the aborted record. [Kafka consumer configuration](https://kafka.apache.org/43/configuration/consumer-configs/#isolation.level) · [Kafka consumer API](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)

## Replay from an offset

```sh
dotnet run -- examples/commit.jsonl --from-offset 1
```

`--from-offset` sets both readers' initial positions and defaults to `0`. The simulator still applies the entire event log in order. In this run, the committed reader's `next` stays at `1` while the LSO is `0`. After commit, it receives the record at `1`, skips the marker, and advances to `3`. The LSO controls how far the partition can serve a committed reader. The reader's `next` is its own position and can be supplied as the starting offset in a later run. [Kafka consumer positions and seeking](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)

## Event log format

Each JSON Lines entry occupies one partition offset, starting at `0`. An append with a `transaction` ID opens or extends that transaction. An ordinary append has a `value` and omits the transaction ID. A `commit` or `abort` marker resolves its open transaction.

```jsonl
{"type":"append","value":"transactional","transaction":"T1"}
{"type":"append","value":"ordinary"}
{"type":"commit","transaction":"T1"}
```

## Verify the demo

Run the acceptance checks with PowerShell 7.2 or later. They run the CLI with both fixtures, replay from offset `1`, and check the error for a malformed event log.

```sh
pwsh -NoProfile -File tests/Verify-Replay.ps1
```
