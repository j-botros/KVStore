//go:build integration

package integration

import (
	"fmt"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// I9: leader election with real processes.

// The leader crashes over and over while clients write through all nodes. No confirmed
// write may be lost, and the clients must be able to go on within seconds.
func TestI9_LeaderCrashes(t *testing.T) {
	requireBoot(t)
	c := newCluster(t, topoSingle(), defaultOpts())
	c.startAll()
	c.settle("")

	const clients = 6
	type progress struct{ attempted, confirmed int }
	var state [clients]progress
	var lastConfirmed, longestGap atomic.Int64
	lastConfirmed.Store(time.Now().UnixNano())
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			for {
				select {
				case <-stop:
					return
				default:
				}
				state[w].attempted++
				// Each client writes ever higher numbers to a key of its own.
				r, err := c.nodes[rng.Intn(len(c.nodes))].put(fmt.Sprintf("lc-%d", w), strconv.Itoa(state[w].attempted))
				if err != nil || r.status != http.StatusOK {
					time.Sleep(5 * time.Millisecond)
					continue
				}
				state[w].confirmed = state[w].attempted
				now := time.Now().UnixNano()
				gap := now - lastConfirmed.Swap(now)
				for old := longestGap.Load(); gap > old && !longestGap.CompareAndSwap(old, gap); old = longestGap.Load() {
				}
			}
		}()
	}

	for range 5 {
		time.Sleep(300 * time.Millisecond)
		leader := c.currentLeader("shard-1")
		leader.kill()
		if next := c.currentLeader("shard-1"); next == leader {
			t.Errorf("%s still leads after it was killed", leader.id)
		}
		time.Sleep(300 * time.Millisecond)
		c.startNode(leader)
		if err := leader.waitMember(settleTimeout); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()

	total := 0
	for w, p := range state {
		total += p.confirmed
		for _, n := range c.nodes {
			if err := eventually(t, replTimeout, func() error {
				_, v, err := n.getValue(fmt.Sprintf("lc-%d", w))
				got, _ := strconv.Atoi(v)
				if err != nil || got < p.confirmed || got > p.attempted {
					return fmt.Errorf("%s: client %d reads write %q, but write %d was confirmed (err=%v)", n.id, w, v, p.confirmed, err)
				}
				return nil
			}); err != nil {
				t.Error(err)
			}
		}
	}
	gap := time.Duration(longestGap.Load())
	t.Logf("about %d writes, the longest pause was %v", total, gap)
	if gap > failoverTimeout {
		t.Errorf("no write was confirmed for %v, want at most %v", gap, failoverTimeout)
	}
}

// The disk of one node is replaced, and once that node has caught up, another one dies.
// What was confirmed before is then only complete on the replaced disk and one other.
func TestI9_ReplacedDiskCounts(t *testing.T) {
	requireBoot(t)
	c := newCluster(t, topoSingle(), defaultOpts())
	c.startAll()
	c.settle("")
	n0, n1, n2 := c.node("n0"), c.node("n1"), c.node("n2")

	n2.kill() // misses all of this
	want := map[string]string{}
	for i := range 20 {
		k := fmt.Sprintf("rd%02d", i)
		n0.mustPut(t, "", k, "v-"+k)
		want[k] = "v-" + k
	}
	n1.kill()
	c.wipe(n1)
	if err := n1.start(); err != nil {
		t.Fatal(err)
	}
	// n1 forgot what it had confirmed, and n2 never had it. They are two of three nodes,
	// but must not go on without n0.
	n0.kill()
	c.startNode(n2)
	time.Sleep(3 * time.Second)
	if r, err := n2.put("rd-too-early", "x"); err == nil && r.status == http.StatusOK {
		t.Fatal("two nodes that both lack confirmed writes took a new one")
	}

	c.startNode(n0)
	for _, n := range c.nodes {
		if err := n.waitMember(settleTimeout); err != nil {
			t.Fatal(err)
		}
	}
	n0.kill()
	putDuringFailover(t, n2, "rd-after", "y")
	awaitModel(t, "", n1, 20, "rd%02d", want)
	awaitModel(t, "", n2, 20, "rd%02d", want)
	if strings.Contains(n1.logs()+n2.logs(), `"level":"ERROR"`) {
		t.Error("a node logged an error")
	}
}
