# `interface/http` package

HTTP transport for KVStore. `StoreController` exposes the key-value API and maps coordinator errors to HTTP status codes; `MonitoringController` serves Prometheus metrics.

| Route | Description |
|---|---|
| `POST /kv` | Set a value. JSON body: `{"key": "...", "value": "..."}`. The value must be text |
| `PUT /kv/{key}` | Set a value to the request body, unchanged |
| `GET /kv/{key}` | Get a value as JSON, or unchanged with `Accept: application/octet-stream` |
| `DELETE /kv/{key}` | Delete a key |
| `GET /metrics` | Prometheus metrics |
| `GET /healthz` | 200 while the process responds |
| `GET /readyz` | 200 when every shard on this node has caught up, else 503 |

| Status | Meaning |
|---|---|
| 400 | Malformed request or empty key |
| 404 | No such key |
| 406 | The value is not text, so JSON cannot hold it; ask for it unchanged |
| 413 | Key and value together are over 16 MiB |
| 503 | No node can serve the request right now, for example without a majority. The response says if a write may have been saved anyway |
| 504 | The request timed out |

### Replication metrics

| Metric | Labels | Meaning |
|---|---|---|
| `kv_shard_leader` | `shard` | 1 if this node leads the shard. A sum of 0 over all nodes means that it has no leader |
| `kv_shard_leader_changes_total` | `shard` | elections and hand-overs this node saw. If it keeps rising, nodes or the network are unstable |
| `kv_shard_term` | `shard` | the shard's Raft term |
| `kv_shard_ready` | `shard` | 1 if this node serves reads of the shard, 0 until it has caught up |
| `kv_replication_pending_entries` | `shard`, `follower` | on the leader: log entries the follower has not confirmed |
| `kv_replication_lag_entries` | `shard` | on a follower: writes it is behind, as far as it knows |

Alert when a shard has no leader, and when the pending entries of a follower keep rising. The lag alone is not enough: a follower that is cut off does not learn of new writes, so its own lag stays the same.

---

## Testing

Run from the repository root:

```bash
# All HTTP tests
go test ./pkg/kvstore/interface/http -v -count=1

# With the race detector
go test ./pkg/kvstore/interface/http -race -count=1

# A single test
go test ./pkg/kvstore/interface/http -run TestName -v -count=1
```

`MonitoringController` registers its metrics with the global Prometheus registry, so it can only be constructed once per test binary; tests create it once in `TestMain`.
