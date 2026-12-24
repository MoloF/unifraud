package output

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"time"

	"github.com/MoloF/unifraud/internal/config"
)

// sender carries messages to one output. It keeps nothing for later: what it
// does not acknowledge it is given again.
type sender interface {
	// send tries once to deliver messages, in their order. It returns how many of
	// them, from the first one on, the output has. With an error the attempt has
	// failed; fewer messages without an error are no failure, the rest is given
	// at once.
	//
	// ctx tells only that the process stops: what is begun is brought to its end,
	// within the timeout of the output, and nothing else is begun.
	//
	// The error goes to the log: it names no address of a webhook, no secret and
	// nothing of a message.
	send(ctx context.Context, messages []Message) (delivered int, err error)
	// close frees what the sender holds.
	close()
}

// Relay carries the messages of the queue of one output to the output, one
// pack after another, and deletes what is delivered. There must be no other
// relay of the same queue at work.
type Relay struct {
	name   string
	queue  *queue
	sender sender
	batch  int
	retry  config.Retry

	// wait sleeps for a while and returns false when ctx is done before the end.
	// random gives a number from 0 to 1 without 1. Both are here for the tests.
	wait   func(ctx context.Context, delay time.Duration) bool
	random func() float64
}

// NewRelay prepares the relay of an output of a checked config. The output is
// first asked for in Run; the file of tls.ca_file is read here. A relay that
// never runs holds nothing.
func (o *Outbox) NewRelay(described *config.Output) (*Relay, error) {
	r := &Relay{
		name:   described.Name,
		queue:  o.queue(described.Name),
		batch:  described.Batch,
		retry:  described.Retry,
		wait:   pause,
		random: rand.Float64,
	}
	switch described.Type {
	case config.OutputKafka:
		k, err := newKafka(described, r.queue.log)
		if err != nil {
			return nil, fmt.Errorf("output %s: %w", described.Name, err)
		}
		r.sender = k
	case config.OutputWebhook:
		r.sender = newWebhook(described, o.now)
	case config.OutputFile:
		r.sender = &lines{output: described.Name, timeout: described.Timeout, stream: o.file(described.Path)}
	case config.OutputStdout:
		r.sender = &lines{output: described.Name, timeout: described.Timeout, stream: o.stdout}
	default:
		return nil, fmt.Errorf("output %s: unknown type %q", described.Name, described.Type)
	}
	return r, nil
}

// Name is the name of the output.
func (r *Relay) Name() string {
	return r.name
}

// Run delivers the messages until ctx is done; then it finishes the attempt it
// is in, deletes what the output has and returns nil. An output that fails never
// ends it: the messages wait and are tried again. An error means the storage has
// failed, and the process must end: without the deletions the relay would send
// the same messages for ever.
func (r *Relay) Run(ctx context.Context) error {
	defer r.sender.close()
	if err := r.run(ctx); err != nil {
		return fmt.Errorf("output %s: %w", r.name, err)
	}
	return nil
}

func (r *Relay) run(ctx context.Context) error {
	// The stop interrupts the waiting only. A message that is delivered and not
	// deleted goes out once more after the next start.
	storage := context.WithoutCancel(ctx)
	failures := 0
	for ctx.Err() == nil {
		pack, err := r.queue.read(storage, r.batch)
		if err != nil {
			return err
		}
		if len(pack) == 0 {
			select {
			case <-r.queue.wake:
			case <-ctx.Done():
			}
			continue
		}
		delivered, failure := r.sender.send(ctx, pack)
		if delivered > 0 {
			if err := r.queue.delete(storage, pack, delivered); err != nil {
				return err
			}
			failures = 0
		}
		if failure == nil {
			continue
		}
		r.queue.log.Write(slog.LevelWarn, "messages are not delivered", 1, slog.String("error", failure.Error()))
		// New messages do not shorten the wait: they stand behind the ones the
		// output does not take.
		if !r.wait(ctx, backoff(r.retry, failures, r.random())) {
			return nil
		}
		failures++
	}
	return nil
}

// backoff is the delay after a failure, when failures came before it in a row.
// It is twice the previous one, up to the largest. random spreads it, so that
// the outputs that failed together do not all come back together; the spread may
// pass the largest delay.
func backoff(retry config.Retry, failures int, random float64) time.Duration {
	delay := retry.Min
	for i := 0; i < failures && delay < retry.Max; i++ {
		if delay > retry.Max/2 {
			delay = retry.Max
		} else {
			delay *= 2
		}
	}
	spread := float64(delay) * (1 - retry.Jitter + 2*retry.Jitter*random)
	if spread >= math.MaxInt64 {
		return math.MaxInt64
	}
	return time.Duration(spread)
}

func pause(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
