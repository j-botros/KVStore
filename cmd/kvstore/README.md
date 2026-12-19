# `cmd/kvstore`

The server entry point. `main.go` reads the config file, opens one storage engine per shard this node holds, connects to peer nodes, starts the gRPC server, waits up to 12 seconds for shards to recover, and starts the HTTP server. On SIGTERM or SIGINT it finishes running requests, closes the engines and exits with status 0.

`CONFIG_PATH`, `NODE_ID` and `DATA_DIR` override the config file's path, `node_id` and `data_dir`.

`topology.go` holds the logic that can be tested without a network:
- `loadConfig`: parses and validates `config.yaml`.
- `resolveTopology`: determines this node's key range, leader/follower role, and the remote shards it routes to.

---

## Testing

Run from the repository root:

```bash
# Config and topology tests
go test ./cmd/kvstore -v -count=1

# A single test
go test ./cmd/kvstore -run TestName -v -count=1
```
