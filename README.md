# LSM key-value store

A C++17 persistent key-value store for Linux. It supports point reads, writes, tombstone deletes, and ordered range scans through a command-line tool and a loopback HTTP service.

## Build and use

Install a C++17 compiler and Make. Python 3 is required to run the integration tests. The pinned cpp-httplib header and its license are included in `vendor/`.

```sh
make
./build/kv data put apple green
./build/kv data get apple
./build/kv data scan a b 100
./build/kv data delete apple
```

`get` writes the raw value and exits with status 1 for a missing key. Invalid arguments and storage errors exit with status 2. Scan results encode bytes as lowercase hex in JSON. For example, key `a` with value `x` is returned as `{"key_hex":"61","value_hex":"78"}`.

Run the HTTP interface with the following command. The optional arguments configure the port and flush threshold in bytes, defaulting to 3500 and 262144.

```sh
./build/kv data serve 3500
```

The server holds an exclusive lock on the database directory. Stop it before opening the same directory with the CLI, or use the HTTP interface while it is running.

```sh
curl -i -X PUT 'http://127.0.0.1:3500/kv?key=apple' --data-binary 'green'
curl -i 'http://127.0.0.1:3500/kv?key=apple'
curl 'http://127.0.0.1:3500/scan?start=a&end=b&limit=100'
curl -i -X DELETE 'http://127.0.0.1:3500/kv?key=apple'
```

| Endpoint | Result |
| --- | --- |
| PUT /kv?key=… | Store the raw request body. Returns 204 after WAL sync. |
| GET /kv?key=… | Return raw bytes as application/octet-stream, or 404. |
| DELETE /kv?key=… | Persist a tombstone. Returns 204, including for an absent key. |
| GET /scan | Return entries in bytewise key order as JSON. Use inclusive start or exclusive after, optional exclusive end, and limit from 1 to 1000. |

URL-encode keys and bounds in HTTP requests. The API accepts keys of 1–1024 bytes and values up to 1 MiB, including empty values. Scans stop at the row limit or after up to 8 MiB of raw key/value data. To continue, hex-decode `last_key_hex`, URL-encode it, and pass it as `after`. An empty page ends the scan. Each page observes its own consistent state. The unauthenticated HTTP API binds to loopback.

## Storage and recovery

```mermaid
flowchart LR
  CLI --> Store
  HTTP --> Store
  Store -->|Append and fsync first| WAL[(WAL)]
  WAL -->|Replay| Mem[Sorted memtable]
  Store -->|Apply acknowledged writes| Mem
  Mem -->|Sorted flush| SST[(Immutable SSTables)]
  SST -->|Bloom filter and key index| Store
  SST --> Worker[Background compaction]
  Worker --> SST
```

1. Writes append length-prefixed, checksummed records to the WAL. Each record includes a sequence number and either a value or a deletion marker. The store syncs the WAL before applying the record to the memtable and returning success.
2. When the memtable or WAL reaches the flush threshold, the store writes the memtable in key order, syncs the new file, and atomically renames it to its final SSTable name. It syncs the directory entry before truncating the WAL. Reloading with both copies present is safe because the newest sequence already covered by tables acts as the WAL checkpoint.
3. On startup, the store opens the SSTables, rebuilds their key-offset indexes and Bloom filters, and replays newer WAL records. An incomplete final WAL record is truncated before new writes. A complete record with an invalid checksum stops recovery. Point reads use the Bloom filter to skip tables that cannot contain the key and read candidate values from disk.
4. When four tables are present, a background worker snapshots the table list and merges the latest record per key by sequence. It syncs and publishes the result before unlinking its inputs. Foreground writes can flush new tables while compaction runs. Tombstones remain in the output so stale values cannot resurface if a crash leaves some input tables in place.

Memtable flushes are synchronous. The index keeps keys and offsets in memory while SSTable values stay on disk. Range scans collect candidate keys within the requested bounds before reading returned values. Compaction uses one worker and keeps tombstones. The implementation targets a single local database, with no replication or multi-page scan snapshots. If a process dies before returning a response, recovery may preserve a complete durable write even though its client did not receive an acknowledgement.

## Tests

```sh
make test
```

The suite exercises both interfaces, forces SSTable flushes and compaction, checks range bounds and tombstones, and restarts the database. Two crash tests use a separate test binary with deterministic stop points. The harness sends SIGKILL with half a WAL frame written and after SSTable publication but before WAL truncation. The normal build excludes both stop points.
