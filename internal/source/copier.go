package source

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/route"
)

// The limits of the copies. A copy is a convenience, so a topic that does not
// answer costs the source this memory and this wait at the stop, and nothing
// else: neither the reading nor Ack waits for it.
const (
	maxCopies     = 1000
	maxCopiesSize = 16 << 20
	// copyTimeout is how long a copy may stay on its way, and half of it is
	// the time of one request.
	copyTimeout      = 10 * time.Second
	copyFlushTimeout = 5 * time.Second
)

// errNoRoom is for a copy that is not sent, because it is too big or because too
// many are on their way.
var errNoRoom = fmt.Errorf("the copy does not fit into the limits of %d records and %d MiB", maxCopies, maxCopiesSize>>20)

// copier sends copies of the records that went to the DLQ to a topic of the
// same cluster. The truth is in the storage: a copy that fails is counted and
// dropped.
type copier struct {
	source  *base
	topic   string
	options []kgo.Opt

	client *kgo.Client
	cancel context.CancelFunc
}

func newCopier(source *base, topic string, connect []kgo.Opt) (*copier, error) {
	c := &copier{source: source, topic: topic}
	c.options = append(c.options, connect...)
	c.options = append(c.options,
		kgo.MaxBufferedRecords(maxCopies),
		kgo.MaxBufferedBytes(maxCopiesSize),
		kgo.RecordDeliveryTimeout(copyTimeout),
		kgo.ProduceRequestTimeout(copyTimeout/2),
		kgo.RequestTimeoutOverhead(copyTimeout/2),
		// An idempotent producer never gives up a record that is on its
		// way, whatever its timeout is.
		kgo.DisableIdempotentWrite(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err := kgo.ValidateOpts(c.options...); err != nil {
		return nil, fmt.Errorf("the client of dlq_topic: %w", err)
	}
	return c, nil
}

func (c *copier) open() error {
	ctx, cancel := context.WithCancel(context.Background())
	client, err := kgo.NewClient(append(slices.Clone(c.options), kgo.WithContext(ctx))...)
	if err != nil {
		cancel()
		return fmt.Errorf("open the client of dlq_topic: %w", err)
	}
	c.client, c.cancel = client, cancel
	return nil
}

// send puts copies of the failed records on their way and returns at once.
func (c *copier) send(records []event.Record, results []route.Result) {
	for i := range results {
		if results[i].Outcome != route.Failed {
			continue
		}
		copied := c.copyOf(&records[i], results[i].Err)
		if !c.hasRoom(copied) {
			c.sent(copied, errNoRoom)
			continue
		}
		// The body is a part of everything that came from the broker with
		// it, and that would stay in memory as long as the copy is on its
		// way.
		copied.Value = bytes.Clone(copied.Value)
		// The stop of the source leaves the copies on their way the time of
		// close, so its ctx is not theirs.
		c.client.TryProduce(context.Background(), copied, c.sent)
	}
}

// hasRoom tells whether a copy fits into the limits beside those that are on
// their way. Only send adds copies, so there is no less room when it returns.
func (c *copier) hasRoom(copied *kgo.Record) bool {
	// This is the size the client counts.
	size := len(copied.Key) + len(copied.Value)
	for _, header := range copied.Headers {
		size += len(header.Key) + len(header.Value)
	}
	return c.client.BufferedProduceRecords() < maxCopies &&
		c.client.BufferedProduceBytes()+int64(size) <= maxCopiesSize
}

func (c *copier) sent(copied *kgo.Record, err error) {
	if err == nil {
		return
	}
	c.source.copyErrors.Add(1)
	c.source.log.write(slog.LevelWarn, "copies of DLQ records are not sent", 1,
		slog.String("dlq_topic", c.topic), slog.String("error", err.Error()))
}

// copyOf makes the copy of a record. Everything in it but the body is its own.
func (c *copier) copyOf(record *event.Record, failure *route.Error) *kgo.Record {
	headers := make([]kgo.RecordHeader, 0, len(record.Headers)+6)
	add := func(name, value string) {
		headers = append(headers, kgo.RecordHeader{Key: name, Value: []byte(value)})
	}
	for _, name := range slices.Sorted(maps.Keys(record.Headers)) {
		add(name, record.Headers[name])
	}
	add("x-dlq-source", record.Source)
	add("x-dlq-topic", record.Topic)
	add("x-dlq-partition", strconv.Itoa(int(record.Partition)))
	add("x-dlq-offset", strconv.FormatInt(record.Offset, 10))
	add("x-dlq-route", failure.Route)
	add("x-dlq-error", cutError(failure.Error()))
	return &kgo.Record{Topic: c.topic, Key: []byte(record.Key), Value: record.Value, Headers: headers}
}

// close gives the copies on their way a short time and drops the rest. Every
// copy is counted when it returns.
func (c *copier) close() {
	c.flush(copyFlushTimeout)
	c.cancel()
	c.client.Close()
	// Close drops what is left, but the client calls sent for it a little
	// later.
	c.flush(time.Second)
}

func (c *copier) flush(limit time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	// The only error is that of ctx; sent counts the copies that are lost.
	_ = c.client.Flush(ctx)
}
