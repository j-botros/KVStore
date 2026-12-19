//go:build integration

package integration

import (
	"os"
	"path/filepath"
	"testing"
)

// I8: running as a container would.

// Nodes that share one config file get their identity and data directory from the
// environment.
func TestI8_IdentityFromEnvironment(t *testing.T) {
	requireBoot(t)
	c := newCluster(t, topoSingle(), defaultOpts())
	shared := filepath.Join(t.TempDir(), "shared.yaml")
	// Only the ports still differ, because all nodes run on one machine.
	for _, n := range c.nodes {
		own, err := os.ReadFile(n.configPath())
		if err != nil {
			t.Fatal(err)
		}
		path := shared + "." + n.id
		if err := os.WriteFile(path, replaceNodeID(t, string(own), "set-by-env"), 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(n.configPath()); err != nil {
			t.Fatal(err)
		}
		n.env = []string{"NODE_ID=" + n.id, "DATA_DIR=" + filepath.Join(n.dir, "env-data"), "CONFIG_PATH=" + path}
	}
	c.startAll()
	c.settle("")
	c.node("n1").mustPut(t, "", "k", "v")
	for _, n := range c.nodes {
		if _, err := os.Stat(filepath.Join(n.dir, "env-data", "shard-1", "wal")); err != nil {
			t.Errorf("%s does not use DATA_DIR: %v", n.id, err)
		}
	}
}

func replaceNodeID(t *testing.T, cfg, id string) []byte {
	t.Helper()
	return []byte(replaceLine(t, cfg, "node_id:", "  node_id: "+id))
}
