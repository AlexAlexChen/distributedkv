# DistributedKV

A distributed Key-Value storage system with Multi-Raft architecture:
linearizable key-value operations, consistent hashing across shards,
ReadIndex/FollowerRead reads, AsyncApply, MVCC, and pluggable storage
engines (RocksDB, B+ tree, hash table).

## Running the demo (macOS)

Prerequisites: **JDK 17** (11+ should work; verified on 17) and Gradle 8.5
(`brew install gradle`, or generate the wrapper jar once — see note below).

```bash
# 1. Build the fat jar (main sources only; the test sources under src/test
#    target an older API and do not compile — see "Known gaps")
gradle fatJar -x test
# -> build/libs/distributedkv-1.0-SNAPSHOT-all.jar

# 2. Start a single node (terminal 1)
java -jar build/libs/distributedkv-1.0-SNAPSHOT-all.jar \
  -n node1 -p 10000 \
  --seed-nodes localhost:10000 --node-ids node1 \
  --shards 1 --replication 1 --data-dir data/node1
# Wait for: "DistributedKV node node1 listening on localhost:10000"
# and "Became leader of group shard-0" (election takes ~1s)

# 3. Put / Get / Delete (terminal 2)
java -cp build/libs/distributedkv-1.0-SNAPSHOT-all.jar \
  com.distributedkv.client.KVClientCLI --server localhost:10000 put hello world
# OK
java -cp build/libs/distributedkv-1.0-SNAPSHOT-all.jar \
  com.distributedkv.client.KVClientCLI --server localhost:10000 get hello
# world
java -cp build/libs/distributedkv-1.0-SNAPSHOT-all.jar \
  com.distributedkv.client.KVClientCLI --server localhost:10000 delete hello
# OK
java -cp build/libs/distributedkv-1.0-SNAPSHOT-all.jar \
  com.distributedkv.client.KVClientCLI --server localhost:10000 get hello
# NOT_FOUND

# 4. Kill / restart / recovery
#    Ctrl-C (or kill -9) the server in terminal 1, then restart it with the
#    exact same command and data dir. Previously written keys are still
#    readable (Raft log + RocksDB under data/node1), and deleted keys stay
#    deleted.
```

The helper scripts wrap the same commands (jar path overridable via
`JAR_FILE`):

```bash
./bin/start-server.sh -n node1 -p 10000 --seed-nodes localhost:10000 \
  --node-ids node1 --shards 1 --replication 1 --data-dir data/node1
./bin/client-cli.sh --server localhost:10000 put hello world
./bin/client-cli.sh --server localhost:10000 get hello
./bin/stop-server.sh
```

Interactive client: `./bin/client-cli.sh --server localhost:10000 interactive`
then `put KEY VALUE`, `get KEY`, `delete KEY`, `exit`.

### Wrapper note

`gradlew` and `gradle/wrapper/gradle-wrapper.properties` are in the repo,
but `gradle/wrapper/gradle-wrapper.jar` (a binary) is not — it could not be
pushed through the text-only connector used for the repair commit.
Generate it once with a system Gradle (`gradle wrapper --gradle-version 8.5`)
and `./gradlew fatJar -x test` works from then on; or just use system
`gradle` as above.

### Configuration

`config/server.conf`, `config/client.conf`, and `config/cluster.conf` hold
the full property sets. Pass `-c config/server.conf` to `Main` to load one;
CLI flags (`-n`, `-p`, `--host`, `--data-dir`, `--seed-nodes`, `--node-ids`,
`--shards`, `--replication`, `--storage-type ROCKSDB|BTREE|HASHTABLE`)
override file values. The shipped `server.conf` describes a 3-node,
16-shard cluster; the demo above overrides it down to one node/one shard.

## Project structure

- **raft**: Multi-Raft consensus (election, log replication, AsyncApply,
  ReadIndex, FollowerRead, snapshots, file-backed Raft storage)
- **storage**: storage engines (RocksDB / B+ tree / hash table), MVCC,
  sharding with consistent hashing
- **network**: Netty RPC client/server, length-prefixed message codec
- **server / client**: `KVServer` node and `KVClient` + CLI
- **common / config**: Result/Status, metrics, consistent hashing, configs

## Known gaps (honest status)

- Verified end-to-end: single node, Put/Get/Delete, kill -9 + restart
  recovery. Multi-node replication paths compile but were **not**
  verified end-to-end; peer RPC responses are fire-and-forget
  (`RaftPeer.sendRpc` does not await a typed response).
- `src/test` targets an older, incompatible API (JUnit 4, different
  client/config signatures) and does not compile; build with `-x test`.
- The wire codec (`ProtobufCodec`) uses Java serialization, not protobuf:
  no `.proto` definitions exist in this repo, so the original
  generated-class references could never compile. Class name kept for
  call-site compatibility.
- `scan` and `stats` CLI commands are not implemented by the server
  (they return an explicit UNIMPLEMENTED error).
- `ClusterManager`/`NodeManager` are constructed by `KVServer` but not
  started (their `start()` would duplicate shard/group creation and RPC
  startup); membership changes/rebalancing are not wired into the
  running node.
- File-backed Raft log rewrites the whole log file per append (atomic
  rename) — correct for demo scale, not for production throughput.
- Performance figures in `docs/` are design targets, not measured results
  from this codebase.

## Documentation

- [Architecture Overview](docs/architecture.md)
- [API Documentation](docs/api.md)
- [Deployment Guide](docs/deployment.md)
- [Performance Tuning](docs/performance.md)

## License

MIT
