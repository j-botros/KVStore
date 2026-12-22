//go:build integration

package integration

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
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

// SIGTERM must let running requests finish, then exit with status 0, and lose no
// acknowledged write.
func TestI8_GracefulShutdown(t *testing.T) {
	requireBoot(t)
	c := newCluster(t, topoSingle(), defaultOpts())
	c.startAll()
	c.settle("")
	leader := c.node("n0")

	var mu sync.Mutex
	want := map[string]string{}
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				k := fmt.Sprintf("gs%d-%04d", w, i)
				r, err := leader.put(k, "v")
				if err != nil {
					// A new connection may be refused, but a request that was accepted
					// must not be cut off.
					if !errors.Is(err, syscall.ECONNREFUSED) {
						t.Errorf("PUT during shutdown: %v", err)
					}
					return
				}
				if r.status != http.StatusOK {
					t.Errorf("PUT during shutdown: %v", r)
					return
				}
				mu.Lock()
				want[k] = "v"
				mu.Unlock()
			}
		}()
	}
	time.Sleep(300 * time.Millisecond)
	leader.signal(syscall.SIGTERM)
	if !leader.waitExit(15 * time.Second) {
		t.Fatal("still running 15s after SIGTERM")
	}
	wg.Wait()
	if err := leader.exitErr(); err == nil || err.Error() != "exited with status 0" {
		t.Errorf("exit = %v, want status 0", err)
	}
	if len(want) == 0 {
		t.Fatal("no write succeeded before the shutdown")
	}

	c.startNode(leader)
	for k := range want {
		if err := leader.hasValue(k, "v"); err != nil {
			t.Errorf("acknowledged write after restart: %v", err)
		}
	}
	c.settle("")
}

// When a leader is stopped on purpose, clients of the other nodes must not notice: no
// write fails, and none has to wait for an election, which takes at least a second.
func TestI8_PlannedStopIsSeamless(t *testing.T) {
	requireBoot(t)
	c := newCluster(t, topoSingle(), defaultOpts())
	c.startAll()
	c.settle("")
	leader, n1 := c.node("n0"), c.node("n1")

	stop := make(chan struct{})
	done := make(chan time.Duration)
	go func() {
		var worst time.Duration
		for i := 0; ; i++ {
			select {
			case <-stop:
				done <- worst
				return
			default:
			}
			r, err := n1.put(fmt.Sprintf("ps%04d", i), "v")
			if err != nil || r.status != http.StatusOK {
				t.Errorf("PUT %d during the stop: got %v err=%v, want 200", i, r, err)
			}
			worst = max(worst, r.dur)
		}
	}()
	time.Sleep(300 * time.Millisecond)
	leader.signal(syscall.SIGTERM)
	if !leader.waitExit(15 * time.Second) {
		t.Error("still running 15s after SIGTERM")
	}
	time.Sleep(300 * time.Millisecond)
	close(stop)
	if worst := <-done; worst > 900*time.Millisecond {
		t.Errorf("a write took %v", worst)
	}
}
