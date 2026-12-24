package output

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/source"
)

const (
	// maxPackSize is the largest batch of records the client sends, in bytes
	// before compression. It is the default of the client and of the brokers.
	maxPackSize = 1_000_012
	// packOverhead and recordOverhead are no less than what a batch and a record
	// in it take beside the keys and the values.
	packOverhead   = 100
	recordOverhead = 32
)

// kafka sends messages as records of a topic. The key of a record is the entity
// of the message, so the messages of an entity share a partition and keep their
// order there.
type kafka struct {
	timeout time.Duration
	options []kgo.Opt

	// client is nil until the first attempt.
	client *kgo.Client
	// failed tells that the attempt before has failed.
	failed bool
}

// newKafka prepares the client of an output and connects to nobody.
func newKafka(described *config.Output, log *source.SparseLog) (*kafka, error) {
	connect, err := source.Connection(described.Brokers, described.SASL, described.TLS, log)
	if err != nil {
		return nil, err
	}
	k := &kafka{timeout: described.Timeout, options: connect}
	k.options = append(k.options,
		kgo.DefaultProduceTopic(described.Topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchMaxBytes(maxPackSize),
		// A pack is put together first and goes then. Without this a part of it
		// could leave before the rest is there.
		kgo.ManualFlushing(),
		kgo.MaxBufferedRecords(described.Batch),
		// An idempotent producer does not give up a record that is on its way.
		// With this it does, when the time of the attempt is over; the message
		// may come twice then, with the same ID. The abort in produce does not
		// replace it: that one gives up the records, and the next attempt would
		// still stand behind a request that no broker answers.
		kgo.AllowIdempotentProduceCancellation(),
		// The brokers and the connection wait no longer than the attempt does,
		// within what the client takes.
		kgo.ProduceRequestTimeout(min(max(described.Timeout, 100*time.Millisecond), math.MaxInt32*time.Millisecond)),
		kgo.RequestTimeoutOverhead(min(max(described.Timeout, 100*time.Millisecond), 15*time.Minute)),
		// The client gives up a partition that the topic no longer has after five
		// looks at the topic, and only those count that come while a record waits.
		// By itself it lets 5 s pass between two looks: a shorter attempt would be
		// over before them, time and again, and the output would stand. With a tenth
		// all five fit into one attempt. The price is ten small requests in every
		// timeout for as long as a partition has no leader. The bounds are the least
		// the client takes and what it does by itself.
		kgo.MetadataMinAge(min(max(described.Timeout/10, 10*time.Millisecond), 5*time.Second)),
	)
	if err := kgo.ValidateOpts(k.options...); err != nil {
		return nil, fmt.Errorf("the client: %w", err)
	}
	return k, nil
}

func (k *kafka) send(ctx context.Context, messages []Message) (int, error) {
	// The stop does not take the attempt back, only its time does.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), k.timeout)
	defer cancel()
	messages = messages[:fitting(messages)]
	// After a failure the head goes alone. A broker turns down the whole batch of
	// a partition, and other partitions take theirs: a head the topic never takes
	// would bring what stands behind it once more with every attempt.
	head := 0
	if k.failed {
		var err error
		if head, err = k.produce(ctx, messages[:1]); err != nil {
			return 0, err
		}
	}
	rest, err := k.produce(ctx, messages[head:])
	k.failed = err != nil
	return head + rest, err
}

// fitting returns how many messages from the head go in one call: at least one,
// and more only while all of them fit into one batch. So a partition has at most
// one batch on its way, and none can come in behind another that is turned
// down. A message that is too big for the client goes alone, or the ones behind
// it would leave without it.
func fitting(messages []Message) int {
	size := packOverhead
	for i := range messages {
		size += recordOverhead + len(messages[i].Entity) + len(messages[i].Body)
		if size > maxPackSize {
			return max(i, 1)
		}
	}
	return len(messages)
}

// produce sends messages in one call and waits until the brokers have answered
// for each or ctx is over. It returns how many of them, from the first one on,
// are acknowledged, and why the next one is not.
func (k *kafka) produce(ctx context.Context, messages []Message) (int, error) {
	if len(messages) == 0 {
		return 0, nil
	}
	if k.client == nil {
		client, err := kgo.NewClient(k.options...)
		if err != nil {
			return 0, fmt.Errorf("open the client: %w", err)
		}
		k.client = client
	}
	errs := make([]error, len(messages))
	var answers sync.WaitGroup
	answers.Add(len(messages))
	for i := range messages {
		record := &kgo.Record{Key: []byte(messages[i].Entity), Value: messages[i].Body}
		k.client.TryProduce(ctx, record, func(_ *kgo.Record, err error) {
			errs[i] = err
			answers.Done()
		})
	}
	if err := k.client.Flush(ctx); err != nil {
		// The client gives up a record by the time of ctx only at some points of
		// its work: one whose partition has lost its leader waits for the next look
		// at the topic. This makes the client answer for every record now, and it
		// takes a new epoch: a request that is still under way cannot come in
		// behind the next ones.
		k.client.UnsafeAbortBufferedRecords()
		// The next attempt finds the buffer empty.
		_ = k.client.Flush(context.WithoutCancel(ctx))
	}
	answers.Wait()
	for i, err := range errs {
		if err != nil {
			k.renew(err)
			return i, reasonOf(err)
		}
	}
	return len(messages), nil
}

// renew closes the client after an error that it would keep, so that the next
// attempt opens another one. A client keeps three of them however long it lives:
// the refusal of a producer ID, a topic that is deleted and made anew, whose old
// ID it holds on to, and a partition that the topic no longer has. The last one
// comes as an error the client does not export, so what leaves the client open
// is named here, and everything else closes it.
func (k *kafka) renew(err error) {
	switch {
	case outOfTime(err):
		// The brokers are slow or away, and the client goes on looking for them.
	case errors.Is(err, kerr.MessageTooLarge):
		// It is about one message.
	case kerr.IsRetriable(err) && !errors.Is(err, kerr.UnknownTopicID):
		// It passes by itself, and the client asks again. The unknown ID counts as
		// one of these, but the client answers so itself and asks nobody.
	default:
		k.close()
	}
}

// outOfTime tells that the attempt was over before the brokers answered for a
// record.
func outOfTime(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, kgo.ErrAborting)
}

// reasonOf is the error of a record for the log.
func reasonOf(err error) error {
	if outOfTime(err) {
		return errors.New("no acknowledgement within the timeout")
	}
	return err
}

func (k *kafka) close() {
	if k.client != nil {
		k.client.Close()
		k.client = nil
	}
}
