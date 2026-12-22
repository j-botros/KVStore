package coordinator

import (
	"context"
	"time"

	"kvstore/pkg/kvstore/raft"
)

const (
	entriesTimeout = 10 * time.Second // for messages with entries, which can be large
	signalTimeout  = time.Second
)

// outbox sends Raft messages to one node. Entries travel separately from heartbeats
// and votes, so a large value does not make the leader look dead.
type outbox struct {
	g       *group
	id      string
	client  NodeClient
	entries chan raft.Message
	signals chan raft.Message
}

func newOutbox(g *group, id string, client NodeClient) *outbox {
	return &outbox{g: g, id: id, client: client,
		entries: make(chan raft.Message, 4*maxInflight), signals: make(chan raft.Message, 64)}
}

func (o *outbox) start() {
	o.g.shard.bg.Add(2)
	go o.run(o.entries, entriesTimeout)
	go o.run(o.signals, signalTimeout)
}

// add queues a message. If the queue is full the message is lost, which Raft copes
// with.
func (o *outbox) add(m raft.Message) {
	queue := o.signals
	if m.Type == raft.MsgAppend {
		queue = o.entries
	}
	select {
	case queue <- m:
	default:
	}
}

func (o *outbox) run(queue <-chan raft.Message, timeout time.Duration) {
	s := o.g.shard
	defer s.bg.Done()
	failing := false
	for {
		var batch []raft.Message
		select {
		case m := <-queue:
			batch = append(batch, m)
		case <-s.ctx.Done():
			return
		}
		size := batch[0].Size()
		for more := true; more && size < maxAppendBytes; {
			select {
			case m := <-queue:
				batch, size = append(batch, m), size+m.Size()
			default:
				more = false
			}
		}

		ctx, cancel := context.WithTimeout(s.ctx, timeout)
		err := o.client.SendRaft(ctx, batch)
		cancel()
		if s.ctx.Err() != nil {
			return
		}
		if (err != nil) != failing {
			failing = err != nil
			if queue == (<-chan raft.Message)(o.signals) { // one report per node is enough
				if failing {
					s.log.Warn("lost contact with a node", "peer", o.id, "error", err)
				} else {
					s.log.Info("in contact with a node again", "peer", o.id)
				}
			}
		}
		if err != nil {
			o.g.call(func() { o.g.raft.Unreachable(o.id) })
		}
	}
}
