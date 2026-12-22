//go:build integration

package integration

import (
	"flag"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// I7: concurrency, observability, and an opt-in soak.

// Many clients against every node of T-single, with distinct keys per client and
// a few hot keys shared by all. Afterwards every node must agree with the leader.
func TestI7_ConcurrentClients(t *testing.T) {
	requireBoot(t)
	c := newCluster(t, topoSingle(), defaultOpts())
	c.startAll()
	c.settle("")
	leader := c.node("n0")

	const clients, opsPerClient, hotKeys = 8, 60, 5
	written := make([]map[string]string, clients) // per-client exact model of its own keys
	hotValues := map[string]bool{}
	var hotMu sync.Mutex
	var wg sync.WaitGroup
	errs := make(chan string, clients)
	for ci := 0; ci < clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(ci)))
			model := map[string]string{}
			for op := 0; op < opsPerClient; op++ {
				via := c.nodes[rng.Intn(len(c.nodes))]
				var key, val string
				if op%4 == 3 {
					key = fmt.Sprintf("hot%d", rng.Intn(hotKeys))
					val = fmt.Sprintf("c%d-op%d", ci, op)
					hotMu.Lock()
					hotValues[val] = true
					hotMu.Unlock()
				} else {
					key = fmt.Sprintf("cc%d-%02d", ci, rng.Intn(15))
					val = fmt.Sprintf("op%d", op)
				}
				if !strings.HasPrefix(key, "hot") && rng.Intn(5) == 0 {
					r, err := via.del(key)
					// 404 is the correct answer for a key this client never wrote.
					if err != nil || (r.status != http.StatusOK && r.status != http.StatusNotFound) {
						errs <- fmt.Sprintf("DELETE %q via %s: got %v err=%v", key, via.id, r, err)
						return
					}
					delete(model, key)
					continue
				}
				r, err := via.put(key, val)
				if err != nil || r.status != http.StatusOK {
					errs <- fmt.Sprintf("PUT %q via %s: got %v err=%v, want 200", key, via.id, r, err)
					return
				}
				if !strings.HasPrefix(key, "hot") {
					model[key] = val
				}
			}
			written[ci] = model
		}(ci)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}

	// Distinct keys: exact per-client model, on every node.
	for ci, model := range written {
		format := fmt.Sprintf("cc%d-%%02d", ci)
		checkModel(t, "", leader, 15, format, model)
		for _, f := range []*node{c.node("n1"), c.node("n2")} {
			awaitModel(t, bugB3, f, 15, format, model)
		}
	}

	// Hot keys: the leader holds one of the written values, and followers converge to it.
	for h := 0; h < hotKeys; h++ {
		key := fmt.Sprintf("hot%d", h)
		st, lv, err := leader.getValue(key)
		if err != nil {
			t.Fatal(err)
		}
		if st == http.StatusNotFound {
			continue // never picked by any client
		}
		if st != http.StatusOK || !hotValues[lv] {
			t.Errorf("leader %q: status %d value %q, want one of the written values", key, st, lv)
			continue
		}
		for _, f := range []*node{c.node("n1"), c.node("n2")} {
			if err := eventually(t, replTimeout, func() error { return f.hasValue(key, lv) }); err != nil {
				t.Errorf("%s: hot key on follower vs leader: %v", bugB3, err)
			}
		}
	}
}

// /metrics responds and its request counters and key gauge reflect activity.
func TestI7_MetricsReflectActivity(t *testing.T) {
	requireBoot(t)
	c := newCluster(t, topoOneNode(), defaultOpts())
	c.startAll()
	n := c.nodes[0]

	names := []string{
		"kv_get_requests_total", "kv_put_requests_total", "kv_delete_requests_total",
		"kv_keys_total", "kv_wal_size_bytes", "kv_sstable_disk_usage_bytes",
		"kv_memtable_size_bytes", "kv_flush_runs_total", "kv_compaction_runs_total",
	}
	before := map[string]float64{}
	for _, name := range names {
		v, err := n.metric(name)
		if err != nil {
			t.Fatal(err)
		}
		before[name] = v
	}

	for i := 0; i < 5; i++ {
		n.mustPut(t, "", fmt.Sprintf("m%d", i), "v")
	}
	for i := 0; i < 3; i++ {
		if err := n.hasValue(fmt.Sprintf("m%d", i), "v"); err != nil {
			t.Fatal(err)
		}
	}
	n.mustDel(t, "", "m3")
	n.mustDel(t, "", "m4")

	deltas := map[string]float64{"kv_put_requests_total": 5, "kv_get_requests_total": 3, "kv_delete_requests_total": 2}
	for name, d := range deltas {
		v, err := n.metric(name)
		if err != nil {
			t.Fatal(err)
		}
		if v-before[name] != d {
			t.Errorf("%s: went from %v to %v, want +%v", name, before[name], v, d)
		}
	}
	keys, err := n.metric("kv_keys_total")
	if err != nil {
		t.Fatal(err)
	}
	if keys != 3 {
		t.Errorf("kv_keys_total after 5 distinct puts and 2 deletes: got %v, want 3", keys)
	}
	wal, err := n.metric("kv_wal_size_bytes")
	if err != nil {
		t.Fatal(err)
	}
	if wal <= 0 {
		t.Errorf("kv_wal_size_bytes after writes: got %v, want > 0", wal)
	}
}

// TestSoak runs clients against a cluster whose nodes crash and lose their disks, one at
// a time. At the end, every node must hold exactly what was confirmed to the clients.
// KVSTORE_SOAK_DURATION (e.g. "10m") sets the length; default 2m.
func TestSoak(t *testing.T) {
	if f := flag.Lookup("test.run"); f == nil || !strings.Contains(f.Value.String(), "Soak") {
		t.Skip("opt-in soak; run with -run Soak")
	}
	requireBoot(t)
	dur := 2 * time.Minute
	if s := os.Getenv("KVSTORE_SOAK_DURATION"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil {
			t.Fatalf("KVSTORE_SOAK_DURATION: %v", err)
		}
		dur = d
	}
	o := defaultOpts()
	o.memtableMB, o.sstMB, o.l0MB, o.multiplier = 1, 1, 2, 2 // keep flush/compaction busy
	c := newCluster(t, topoSingle(), o)
	c.startAll()
	c.settle("")

	const clients, keysPerClient, soakOpsPerRound = 6, 200, 300
	stop := make(chan struct{})
	models := make([]map[string]string, clients)
	var confirmed atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan string, clients)
	for ci := 0; ci < clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(1000 + ci)))
			model := map[string]string{}
			defer func() { models[ci] = model }()
			payload := strings.Repeat("p", 2048)

			// A write that fails may still have been done, so it is repeated until it is
			// confirmed. No one else writes this client's keys.
			until := func(write func(n *node) (result, error), done ...int) bool {
				start := time.Now()
				for {
					r, err := write(c.nodes[rng.Intn(len(c.nodes))])
					if err == nil && slices.Contains(done, r.status) {
						confirmed.Add(1)
						return true
					}
					if time.Since(start) > 30*time.Second {
						errs <- fmt.Sprintf("client %d: no write succeeded for 30s: %v err=%v", ci, r, err)
						return false
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
			for op := 0; ; op++ {
				select {
				case <-stop:
					return
				default:
				}
				key := fmt.Sprintf("soak%d-%03d", ci, rng.Intn(keysPerClient))
				if rng.Intn(6) == 0 {
					if !until(func(n *node) (result, error) { return n.del(key) }, http.StatusOK, http.StatusNotFound) {
						return
					}
					delete(model, key)
				} else {
					val := fmt.Sprintf("op%d-%s", op, payload)
					if !until(func(n *node) (result, error) { return n.put(key, val) }, http.StatusOK) {
						return
					}
					model[key] = val
				}
				// Reads must not fail on a node that is up. They can return old values.
				n := c.nodes[rng.Intn(len(c.nodes))]
				if gr, err := n.get(key); err == nil && gr.status != http.StatusOK && gr.status != http.StatusNotFound {
					errs <- fmt.Sprintf("GET %q on %s: got %v", key, n.id, gr)
					return
				}
			}
		}(ci)
	}

	// Chaos: crash one node after the other, and let each third one lose its disk.
	deadline := time.Now().Add(dur)
	for i := 0; time.Now().Before(deadline) && !t.Failed(); i++ {
		n := c.nodes[i%len(c.nodes)]
		if i%2 == 0 {
			n = c.currentLeader("shard-1")
		}
		n.kill()
		if i%3 == 2 {
			c.wipe(n)
		}
		c.startNode(n)
		if err := n.waitMember(time.Minute); err != nil {
			t.Error(err)
			break
		}
		base := confirmed.Load()
		if err := eventually(t, time.Minute, func() error {
			if got := confirmed.Load() - base; got < soakOpsPerRound && time.Now().Before(deadline) {
				return fmt.Errorf("%d writes since %s restarted, want %d", got, n.id, soakOpsPerRound)
			}
			return nil
		}); err != nil {
			t.Errorf("soak stalled: %v", err)
		}
		for _, n := range c.nodes {
			if !n.running() {
				t.Errorf("%s exited under soak load: %v", n.id, n.exitErr())
			}
		}
	}
	close(stop)
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
	if t.Failed() {
		return
	}
	t.Logf("%d writes confirmed", confirmed.Load())

	for _, n := range c.nodes {
		for ci, model := range models {
			awaitModel(t, "", n, keysPerClient, fmt.Sprintf("soak%d-%%03d", ci), model)
		}
	}
}

// B-I15 / B-I16: kv_keys_total is the number of live keys: overwrites do not
// change it, and it survives a restart.
func TestI7_KeysTotalGauge(t *testing.T) {
	requireBoot(t)
	c := newCluster(t, topoOneNode(), defaultOpts())
	c.startAll()
	n := c.nodes[0]

	keysTotal := func() float64 {
		t.Helper()
		v, err := n.metric("kv_keys_total")
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	for _, k := range []string{"g1", "g2", "g3"} {
		n.mustPut(t, "", k, "v1")
	}
	if got := keysTotal(); got != 3 {
		t.Fatalf("kv_keys_total after 3 distinct puts: got %v, want 3", got)
	}
	n.mustPut(t, "", "g1", "v2")
	n.mustPut(t, "", "g1", "v3")
	if got := keysTotal(); got != 3 {
		t.Errorf("%s: kv_keys_total after overwriting g1 twice: got %v, want 3", bugBI15, got)
	}

	c.restart(n)
	if err := n.hasValue("g1", "v3"); err != nil {
		t.Fatalf("after restart: %v", err)
	}
	if got := keysTotal(); got != 3 {
		t.Errorf("%s: kv_keys_total after restart with 3 live keys on disk: got %v, want 3", bugBI16, got)
	}
}
