package main

import "testing"

func TestApplyEnv(t *testing.T) {
	var cfg config
	cfg.Server.NodeId, cfg.Server.DataDir = "from-file", "/from-file"
	if got := applyEnv(cfg, func(string) string { return "" }); got.Server.NodeId != "from-file" || got.Server.DataDir != "/from-file" {
		t.Errorf("without variables: %+v, want the file's values", got.Server)
	}
	env := map[string]string{"NODE_ID": "kvstore-1", "DATA_DIR": "/env"}
	if got := applyEnv(cfg, func(k string) string { return env[k] }); got.Server.NodeId != "kvstore-1" || got.Server.DataDir != "/env" {
		t.Errorf("with variables: %+v, want kvstore-1 and /env", got.Server)
	}
}
