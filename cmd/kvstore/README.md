# `cmd/kvstore`

The server entry point. `main.go` reads the config file, opens one storage engine and Raft log per shard this node holds, starts the gRPC server, joins the Raft groups, waits up to 12 seconds for its shards to be ready, and starts the HTTP server. On SIGTERM or SIGINT it hands its shards to other nodes, finishes running requests, closes the engines and exits with status 0.

`CONFIG_PATH`, `NODE_ID` and `DATA_DIR` override the config file's path, `node_id` and `data_dir`.

`topology.go` holds the logic that can be tested without a network:
- `loadConfig`: parses and validates `config.yaml`.
- `resolveTopology`: finds out which shards this node holds, and which it only routes to.

---

## Testing

Run from the repository root:

```bash
# Config and topology tests
go test ./cmd/kvstore -v -count=1

# A single test
go test ./cmd/kvstore -run TestName -v -count=1
```
