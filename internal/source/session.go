package source

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/unifraud/internal/event"
)

const (
	// listTimeout is how long one question about the logs may take.
	listTimeout = 10 * time.Second
	// placeRetry is when a partition that got no place is tried again.
	placeRetry = 10 * time.Second
)

// session is one client of the group, from its opening to its closing. When a
// partition loses its place in the log, the client cannot go on with it, and
// the source opens another session: the one path that gives a partition its
// place, see place, is taken again.
//
// Two goroutines work here. read polls the client and hands the batches over;
// a goroutine of the client calls place when the group gives it partitions.
type session struct {
	source  *Kafka
	client  *kgo.Client
	admin   *kadm.Client
	cancel  context.CancelFunc
	commits *committer

	// mu is held by read from the end of a poll until the batch is
	// acknowledged. So place, which holds it too, never reads the position
	// of a partition while its records are being written.
	mu sync.Mutex
	// next is the offset of the next record of each partition that has a
	// place. A record before it is dropped, and so is a record of a partition
	// without a place.
	next map[partition]int64
	// starts are the places the next batch hands over: the storage does not
	// have them.
	starts map[partition]start
	// retryAt is when the session ends to try the partitions without a place
	// again; zero when there are none.
	retryAt time.Time
	// failure is an error of the storage, met by place.
	failure error
	// news tells that place changed something read has to look at, and
	// stopPoll ends its waiting for records.
	news     bool
	stopPoll context.CancelFunc
}

// start is a place to read a partition from that the storage does not have.
type start struct {
	next int64
	// reset tells that the position the partition had is given up for it.
	reset bool
	// stored is the position the storage had when the place was chosen, or
	// noPosition.
	stored int64
}

// noPosition stands for the position of a partition the storage has none for.
const noPosition = -1

func openSession(source *Kafka) (*session, error) {
	s := &session{source: source, next: make(map[partition]int64), starts: make(map[partition]start), stopPoll: func() {}}
	// The client may call place before NewClient returns, and place needs
	// the client: it waits here until the session is whole.
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	options := append([]kgo.Opt{kgo.WithContext(ctx), kgo.AdjustFetchOffsetsFn(s.place)}, source.options...)
	client, err := kgo.NewClient(options...)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("open the client: %w", err)
	}
	s.client, s.admin, s.cancel = client, kadm.NewClient(client), cancel
	s.commits = newCommitter(ctx, client, source.log)
	return s, nil
}

// close leaves the group and closes the client. Everything in it that waits
// for a broker is cut off after closeTimeout.
func (s *session) close() {
	timer := time.AfterFunc(s.source.closeTimeout, func() {
		s.source.log.write(slog.LevelError, "the client did not close in time and is cut off", 1)
		s.cancel()
	})
	defer timer.Stop()
	defer s.cancel()
	s.commits.close()
	s.client.CloseAllowingRebalance()
}

// read hands over the records until ctx is done or a partition loses its
// place; it returns nil in both cases.
func (s *session) read(ctx context.Context, out chan<- *Batch) error {
	for {
		fetches := s.poll(ctx)
		step, err := s.handle(ctx, out, fetches)
		s.client.AllowRebalance()
		if errors.Is(err, ErrNotTaken) {
			return nil
		}
		if err != nil || step == stepEnd {
			return err
		}
		if step == stepWait && !pause(ctx, restartPause) {
			return nil
		}
	}
}

// step is what read does after a poll is handled.
type step int

const (
	stepPoll step = iota
	// stepWait is stepPoll after a pause: the poll gave nothing but errors.
	stepWait
	stepEnd
)

// poll waits for records, for news from place or for the time of retryAt.
func (s *session) poll(ctx context.Context) kgo.Fetches {
	s.mu.Lock()
	var cancel context.CancelFunc
	if s.retryAt.IsZero() {
		ctx, cancel = context.WithCancel(ctx)
	} else {
		ctx, cancel = context.WithDeadline(ctx, s.retryAt)
	}
	defer cancel()
	s.stopPoll = cancel
	if s.news {
		cancel()
	}
	s.mu.Unlock()
	return s.client.PollRecords(ctx, s.source.maxBatch)
}

// handle takes what a poll gave through the handler of batches.
func (s *session) handle(ctx context.Context, out chan<- *Batch, fetches kgo.Fetches) (step, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ctx.Err() != nil {
		return stepEnd, nil
	}
	if s.failure != nil {
		return stepEnd, s.failure
	}
	s.news = false
	lost, failed := s.checkErrors(fetches)
	var records []event.Record
	if !lost {
		records = s.newRecords(fetches)
	}
	if len(records) > 0 || len(s.starts) > 0 {
		if err := s.deliver(ctx, out, records); err != nil {
			return stepEnd, err
		}
		failed = false
	}
	switch {
	case lost, !s.retryAt.IsZero() && !time.Now().Before(s.retryAt):
		return stepEnd, nil
	case failed:
		return stepWait, nil
	}
	return stepPoll, nil
}

// checkErrors looks at the errors of a poll. lost tells that a partition lost
// its place: the records of the poll are dropped then, they are read again
// from the saved positions. failed tells of an error the client gets over by
// itself.
func (s *session) checkErrors(fetches kgo.Fetches) (lost, failed bool) {
	fetches.EachError(func(topic string, number int32, err error) {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			// The waiting was ended by poll.
			return
		}
		var cut *kgo.ErrDataLoss
		switch {
		case errors.As(err, &cut):
			// The brokers lost the end of the log. New records take the
			// offsets after ResetTo, and they are below the position.
			s.starts[partition{cut.Topic, cut.Partition}] = start{next: cut.ResetTo, reset: true}
			lost = true
		case errors.Is(err, kerr.OffsetOutOfRange), errors.Is(err, kerr.UnknownTopicID):
			lost = true
		default:
			failed = true
		}
		s.source.log.write(slog.LevelWarn, "reading failed", 1,
			slog.String("topic", topic), slog.Int("partition", int(number)), slog.String("error", err.Error()))
	})
	return lost, failed
}

// newRecords returns the records of a poll that are not written yet.
func (s *session) newRecords(fetches kgo.Fetches) []event.Record {
	records := make([]event.Record, 0, fetches.NumRecords())
	fetches.EachRecord(func(r *kgo.Record) {
		next, ok := s.next[partition{r.Topic, r.Partition}]
		if !ok {
			return
		}
		if r.Offset < next {
			// The client goes back by itself when a new leader does not
			// know the epoch of the position, and gives no error. What it
			// reads there is written already or stands in the place of
			// records the brokers lost; the offset does not tell which.
			s.source.log.write(slog.LevelWarn, "records before the position are dropped", 1,
				slog.String("topic", r.Topic), slog.Int("partition", int(r.Partition)),
				slog.Int64("position", next), slog.Int64("offset", r.Offset))
			return
		}
		headers := make(map[string]string, len(r.Headers))
		for _, header := range r.Headers {
			headers[header.Key] = string(header.Value)
		}
		records = append(records, event.Record{
			Source:    s.source.name,
			Topic:     r.Topic,
			Partition: r.Partition,
			Offset:    r.Offset,
			Key:       string(r.Key),
			Headers:   headers,
			Value:     r.Value,
			Time:      r.Timestamp,
		})
	})
	return records
}

// deliver takes the places and records through the handler. Nothing here
// changes before the handler has written them.
func (s *session) deliver(ctx context.Context, out chan<- *Batch, records []event.Record) error {
	positions := make(map[partition]int64)
	starts := make([]Position, 0, len(s.starts))
	resets := uint64(0)
	for p, place := range s.starts {
		starts = append(starts, Position{Topic: p.topic, Partition: p.number, Next: place.next})
		positions[p] = place.next
		if place.reset {
			resets++
		}
	}
	for i := range records {
		positions[partition{records[i].Topic, records[i].Partition}] = records[i].Offset + 1
	}
	results, err := NewBatch(s.source.name, starts, records).Deliver(ctx, out)
	if err != nil {
		return err
	}
	for p := range s.starts {
		delete(s.source.chosen, p)
	}
	clear(s.starts)
	for i := range records {
		s.next[partition{records[i].Topic, records[i].Partition}] = records[i].Offset + 1
	}
	s.source.resets.Add(resets)
	s.source.count(records, results)
	if s.source.copies != nil {
		s.source.copies.send(records, results)
	}
	s.commits.add(positions)
	return nil
}
