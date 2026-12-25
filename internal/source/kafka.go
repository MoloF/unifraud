package source

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/MoloF/unifraud/internal/config"
)

const (
	// restartPause is how long the source waits before it opens a new
	// client, and after an error of a broker.
	restartPause = time.Second
	// closeTimeout is how long the closing of the client may take.
	closeTimeout = 10 * time.Second
)

// Kafka reads topics of Kafka as a member of a consumer group.
//
// The truth about the place of reading is in the storage and not in Kafka: the
// group only shares the partitions out, and the offsets committed to it are
// for the monitoring of lag.
type Kafka struct {
	base
	// latest tells to read a partition without a saved position from its
	// end, not from its beginning.
	latest bool
	// options are the options of the client that reads.
	options []kgo.Opt
	// copies is nil when the source has no topic for copies.
	copies *copier
	// closeTimeout and placeRetry are the constants of these names; a test
	// does not wait that long.
	closeTimeout time.Duration
	placeRetry   time.Duration

	// topicIDs are the IDs of the topics the partitions got their places in: a
	// topic that was deleted and created again has another one.
	// It belongs to the session that runs.
	topicIDs map[partition]kadm.TopicID
	// chosen are the places that are not in the storage yet. A session may
	// close before it hands a place over. The next one goes on from it: by the
	// storage alone it would choose another place and skip what is between.
	// The place of a partition that never comes back stays, for about a
	// hundred bytes.
	// It belongs to the session that runs.
	chosen map[partition]start
}

// partition names a partition of a topic.
type partition struct {
	topic  string
	number int32
}

// NewKafka prepares a source of a checked config. topics are the topics and
// patterns it reads, see config.Subscription. The brokers are first asked for
// in Run; the file of tls.ca_file is read here.
func NewKafka(source *config.Source, topics []string, options Options) (*Kafka, error) {
	k := &Kafka{
		latest:       source.Start == "latest",
		closeTimeout: closeTimeout,
		placeRetry:   placeRetry,
		topicIDs:     make(map[partition]kadm.TopicID),
		chosen:       make(map[partition]start),
	}
	k.init(source.Name, options)

	connect, err := Connection(source.Brokers, source.SASL, source.TLS, k.log)
	if err != nil {
		return nil, fmt.Errorf("source %s: %w", source.Name, err)
	}
	k.options = append(append(k.options, connect...), subscription(topics)...)
	k.options = append(k.options,
		kgo.ConsumerGroup(source.Group),
		kgo.DisableAutoCommit(),
		// Partitions are not taken away while a batch is out, so a batch is
		// always finished by the one who reads its partitions.
		kgo.BlockRebalanceOnPoll(),
		// The session gives every partition its place. When the place is
		// not in the log, the client must say so instead of choosing
		// another one: the session does that, together with the storage.
		kgo.ConsumeStartOffset(kgo.NoResetOffset().AtStart()),
		kgo.ConsumeResetOffset(kgo.NoResetOffset().AtStart()),
	)
	if err := kgo.ValidateOpts(k.options...); err != nil {
		return nil, fmt.Errorf("source %s: %w", source.Name, err)
	}
	if source.DLQTopic != "" {
		if k.copies, err = newCopier(&k.base, source.DLQTopic, connect); err != nil {
			return nil, fmt.Errorf("source %s: %w", source.Name, err)
		}
	}
	return k, nil
}

// Run reads the topics until ctx is done. A broker that is down or refuses the
// login does not end it: the client connects again by itself.
func (k *Kafka) Run(ctx context.Context, out chan<- *Batch) error {
	if k.copies != nil {
		if err := k.copies.open(); err != nil {
			return fmt.Errorf("source %s: %w", k.name, err)
		}
		defer k.copies.close()
	}
	for {
		s, err := openSession(k)
		if err != nil {
			return fmt.Errorf("source %s: %w", k.name, err)
		}
		err = s.read(ctx, out)
		s.close()
		if err != nil {
			return fmt.Errorf("source %s: %w", k.name, err)
		}
		if !pause(ctx, restartPause) {
			return nil
		}
	}
}

// pause waits and returns false when ctx is done before the time is over.
func pause(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
