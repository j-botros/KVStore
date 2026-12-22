//go:build integration

package integration

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

// I6: failure modes.

// slack covers process scheduling and gRPC overhead on top of a configured timeout.
const slack = 2 * time.Second

// expectFailFast checks that a request against an unavailable peer fails (not
// 2xx), within the configured timeout plus slack (no hang), with the status code
// a client can act on (B-8: currently 500 for everything).
func expectFailFast(t *testing.T, what string, r result, err error, timeout time.Duration, wantStatus int) {
	t.Helper()
	if err != nil {
		t.Errorf("%s: client error %v (took %v), want an HTTP error response within %v", what, err, r.dur, timeout+slack)
		return
	}
	if r.status >= 200 && r.status < 300 {
		t.Errorf("%s: got %v, want an error status", what, r)
		return
	}
	if r.dur > timeout+slack {
		t.Errorf("%s: took %v, want <= configured timeout %v + %v slack", what, r.dur, timeout, slack)
	}
	if r.status != wantStatus {
		t.Errorf("%s: %s: got %v, want %d %s", bugB8, what, r, wantStatus, http.StatusText(wantStatus))
	}
}

// failoverTimeout is how long a write may take while the shard elects a new leader.
const failoverTimeout = 5 * time.Second

// putDuringFailover checks that a write succeeds although the shard's leader just died.
func putDuringFailover(t *testing.T, n *node, key, value string) {
	t.Helper()
	r, err := n.put(key, value)
	if err != nil || r.status != http.StatusOK || r.dur > failoverTimeout {
		t.Errorf("PUT %q via %s with the leader down: got %v err=%v, want 200 within %v", key, n.id, r, err, failoverTimeout)
	}
}

// T-multi: with shard-2's leader (kvstore-1) down, the shard gets a new leader, so
// reads and writes keep working through every other node, in all shards. Once
// kvstore-1 is back and has caught up, it leads its shard again.
func TestI6_ShardLeaderDown(t *testing.T) {
	requireBoot(t)
	c := newCluster(t, topoMulti(), defaultOpts())
	c.startAll()
	c.settle(bugB6)
	k0, k1, k2 := c.node("kvstore-0"), c.node("kvstore-1"), c.node("kvstore-2")
	k1.mustPut(t, bugB6, "K-before", "kept")

	k1.kill()
	putDuringFailover(t, k0, "K-during", "0")
	putDuringFailover(t, k2, "K-during", "2")
	for _, n := range []*node{k0, k2} {
		for _, key := range []string{"A-during", "R-during"} {
			putDuringFailover(t, n, key, n.id)
		}
	}
	for _, n := range []*node{k0, k2} {
		if err := eventually(t, replTimeout, func() error {
			return errors.Join(n.hasValue("K-before", "kept"), n.hasValue("K-during", "2"),
				n.hasValue("A-during", k2.id), n.hasValue("R-during", k2.id))
		}); err != nil {
			t.Error(err)
		}
	}
	if r, err := k0.del("K-before"); err != nil || r.status != http.StatusOK {
		t.Errorf("DELETE via the new leader's peers: %v err=%v", r, err)
	}

	c.startNode(k1)
	if err := eventually(t, replTimeout, func() error {
		return errors.Join(k1.hasValue("K-during", "2"), k1.isAbsent("K-before"))
	}); err != nil {
		t.Errorf("the old leader did not catch up: %v", err)
	}
	// It is handed the shard after keeping up for ten seconds.
	if err := eventually(t, 2*replTimeout, func() error {
		if !strings.Contains(k1.logs(), `"leader":"kvstore-1"`) || !strings.Contains(lastLeaderLine(k1, "shard-2"), `"leader":"kvstore-1"`) {
			return errors.New("kvstore-1 does not lead shard-2 again")
		}
		return nil
	}); err != nil {
		t.Error(err)
	}
	k0.mustPut(t, "", "K-after", "x")
}

// lastLeaderLine returns the last log line of a node about a shard's leader.
func lastLeaderLine(n *node, shard string) string {
	last := ""
	for _, l := range strings.Split(n.logs(), "\n") {
		if strings.Contains(l, "leader") && strings.Contains(l, `"shard":"`+shard+`"`) {
			last = l
		}
	}
	return last
}

// T-single: the shard survives the loss of its leader, but not of a second node: then
// there is no majority. Writes must fail with 503 in time, and reads keep working.
func TestI6_LeaderDown(t *testing.T) {
	requireBoot(t)
	c := newCluster(t, topoSingle(), defaultOpts())
	c.startAll()
	c.settle("")
	leader, n1, n2 := c.node("n0"), c.node("n1"), c.node("n2")

	want := map[string]string{}
	for i := 0; i < 10; i++ {
		k := fmt.Sprintf("ld%02d", i)
		leader.mustPut(t, "", k, "v-"+k)
		want[k] = "v-" + k
	}

	leader.kill()
	putDuringFailover(t, n1, "ld00", "during")
	want["ld00"] = "during"
	n2.mustDel(t, "", "ld01")
	delete(want, "ld01")
	awaitModel(t, "", n1, 10, "ld%02d", want)
	awaitModel(t, "", n2, 10, "ld%02d", want)

	n2.kill()
	// The first write can still find a leader that has not noticed yet. It then waits for
	// a majority until its timeout.
	r, err := n1.put("ld-alone", "x")
	if err != nil || (r.status != http.StatusServiceUnavailable && r.status != http.StatusGatewayTimeout) {
		t.Errorf("PUT without a majority: got %v err=%v, want 503 or 504", r, err)
	}
	r, err = n1.put("ld-alone", "x")
	expectFailFast(t, "PUT without a majority", r, err, 5*time.Second, http.StatusServiceUnavailable)
	r, err = n1.del("ld02")
	expectFailFast(t, "DELETE without a majority", r, err, 5*time.Second, http.StatusServiceUnavailable)
	checkModel(t, "", n1, 10, "ld%02d", want)

	c.startNode(leader)
	c.startNode(n2)
	c.settle("")
	n1.mustPut(t, "", "ld-after", "back")
	for _, n := range c.nodes {
		awaitModel(t, "", n, 10, "ld%02d", want)
	}
}

// A leader that accepts connections but never answers (SIGSTOP) must not hang
// requests: they end in time, and soon succeed through a new leader. When the old one
// wakes up, it must not disturb anything.
func TestI6_TimeoutsRespected(t *testing.T) {
	requireBoot(t)
	o := defaultOpts()
	o.putS, o.deleteS = 2, 2
	c := newCluster(t, topoSingle(), o)
	c.startAll()
	c.settle("")
	leader, n1, n2 := c.node("n0"), c.node("n1"), c.node("n2")
	leader.mustPut(t, "", "to-key", "v")

	leader.pause()
	t.Cleanup(leader.resume)
	r, err := n1.put("to-key", "w")
	if err != nil || (r.status != http.StatusGatewayTimeout && r.status != http.StatusServiceUnavailable) || r.dur > 2*time.Second+slack {
		t.Errorf("PUT with the leader frozen: got %v err=%v, want 504 or 503 in time", r, err)
	}
	if err := eventually(t, failoverTimeout, func() error {
		r, err := n2.put("to-key", "x")
		if err != nil || r.status != http.StatusOK {
			return fmt.Errorf("PUT via n2 with the leader frozen: %v err=%v", r, err)
		}
		return nil
	}); err != nil {
		t.Error(err)
	}

	leader.resume()
	for _, n := range c.nodes {
		if err := eventually(t, replTimeout, func() error { return n.hasValue("to-key", "x") }); err != nil {
			t.Error(err)
		}
	}
	leader.mustPut(t, "", "to-after", "ok")
}

// Invalid configs make the binary exit non-zero with a message naming the problem.
//
// Deliberately not gated on requireBoot: this tests startup *failure*, so it must
// run even while B-1 keeps valid configs from booting. Under B-1 every config
// loads as all-zero, so the level0_max_size_mb check fires first for every case:
// "level0_max_size_mb=0" passes vacuously, and the multiplier cases fail tagged
// B-1 because the validation they target is never reached.
func TestI6_BadConfigExitsNonZero(t *testing.T) {
	const l0Msg = "level0_max_size_mb must be greater than 0"
	cases := []struct {
		name    string
		mutate  func(t *testing.T, cfg string) string // nil = remove config.yaml
		wantLog string
	}{
		{"level0_max_size_mb=0", func(t *testing.T, s string) string {
			return replaceLine(t, s, "level0_max_size_mb:", "  level0_max_size_mb: 0")
		}, l0Msg},
		{"level_size_multiplier=1", func(t *testing.T, s string) string {
			return replaceLine(t, s, "level_size_multiplier:", "  level_size_multiplier: 1")
		}, "level_size_multiplier must be greater than 1"},
		{"level_size_multiplier=0", func(t *testing.T, s string) string {
			return replaceLine(t, s, "level_size_multiplier:", "  level_size_multiplier: 0")
		}, "level_size_multiplier must be greater than 1"},
		{"malformed yaml", func(t *testing.T, s string) string { return s + "\n  : : [unbalanced\n" }, "Failed to parse config.yaml"},
		{"missing config.yaml", nil, "Failed to read config.yaml"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newCluster(t, topoOneNode(), defaultOpts())
			n := c.nodes[0]
			if tc.mutate == nil {
				if err := os.Remove(n.configPath()); err != nil {
					t.Fatal(err)
				}
			} else {
				b, err := os.ReadFile(n.configPath())
				if err != nil {
					t.Fatal(err)
				}
				if err := n.writeConfig(tc.mutate(t, string(b))); err != nil {
					t.Fatal(err)
				}
			}
			if err := n.start(); err != nil {
				t.Fatal(err)
			}
			if !n.waitExit(readyTimeout) {
				t.Fatalf("binary with %s is still running after %v, want it to exit non-zero", tc.name, readyTimeout)
			}
			if err := n.exitErr(); err == nil || strings.Contains(err.Error(), "status 0") {
				t.Errorf("binary with %s: exit = %v, want non-zero", tc.name, err)
			}
			log := n.logs()
			if !strings.Contains(log, tc.wantLog) {
				prefix := ""
				if tc.wantLog != l0Msg && strings.Contains(log, l0Msg) {
					prefix = tag(bugB1) // the config never loaded, so the earlier l0 check fired instead
				}
				t.Errorf("%sbinary with %s: log does not mention %q:\n%s", prefix, tc.name, tc.wantLog, log)
			}
		})
	}
}

func replaceLine(t *testing.T, s, prefix, repl string) string {
	t.Helper()
	lines := strings.Split(s, "\n")
	for i, l := range lines {
		if strings.HasPrefix(strings.TrimSpace(l), prefix) {
			lines[i] = repl
			return strings.Join(lines, "\n")
		}
	}
	t.Fatalf("harness: no line %q in config", prefix)
	return ""
}
