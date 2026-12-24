package source

import (
	"context"
	"log/slog"
	"maps"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// commitTimeout is how long one commit may take.
const commitTimeout = 5 * time.Second

// committer commits positions to Kafka, where the monitoring of lag looks at
// them; nothing reads them back. It has a goroutine of its own, so that a
// broker that does not answer holds nothing: commits do not pile up, the next
// one carries the latest positions.
type committer struct {
	client *kgo.Client
	log    *sparseLog

	mu        sync.Mutex
	positions map[partition]int64

	// wake has a place for one signal: the positions behind it are taken
	// all at once.
	wake chan struct{}
	done chan struct{}
}

func newCommitter(ctx context.Context, client *kgo.Client, log *sparseLog) *committer {
	c := &committer{client: client, log: log, positions: make(map[partition]int64), wake: make(chan struct{}, 1), done: make(chan struct{})}
	go c.run(ctx)
	return c
}

// add puts positions in line and returns at once. It is not called after
// close.
func (c *committer) add(positions map[partition]int64) {
	c.mu.Lock()
	maps.Copy(c.positions, positions)
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
		// The signal that is already there covers these positions too.
	}
}

// close commits what is left and ends the goroutine.
func (c *committer) close() {
	close(c.wake)
	<-c.done
}

func (c *committer) run(ctx context.Context) {
	defer close(c.done)
	for range c.wake {
		c.commit(ctx)
	}
}

func (c *committer) commit(ctx context.Context) {
	c.mu.Lock()
	offsets := make(map[string]map[int32]kgo.EpochOffset)
	for p, next := range c.positions {
		if offsets[p.topic] == nil {
			offsets[p.topic] = make(map[int32]kgo.EpochOffset)
		}
		offsets[p.topic][p.number] = kgo.EpochOffset{Epoch: -1, Offset: next}
	}
	clear(c.positions)
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(ctx, commitTimeout)
	defer cancel()
	c.client.CommitOffsetsSync(ctx, offsets, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, response *kmsg.OffsetCommitResponse, err error) {
		if err != nil {
			c.failed(err)
			return
		}
		for _, topic := range response.Topics {
			for _, p := range topic.Partitions {
				if err := kerr.ErrorForCode(p.ErrorCode); err != nil {
					c.failed(err)
					return
				}
			}
		}
	})
}

// failed tells of a commit that did not pass. The next one mends it.
func (c *committer) failed(err error) {
	c.log.write(slog.LevelWarn, "offsets are not committed to kafka", 1, slog.String("error", err.Error()))
}
