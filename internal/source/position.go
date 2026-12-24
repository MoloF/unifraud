package source

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"strconv"

	"github.com/MoloF/unifraud/internal/store"
)

// Position is where the reading of a partition goes on.
type Position struct {
	Topic     string
	Partition int32
	// Next is the offset of the next record.
	Next int64
}

// The value of a position is a byte of version and the offset, big-endian.
const (
	positionVersion = 1
	positionSize    = 1 + 8
)

// PutPosition adds to a batch of the storage the position of a source in a
// partition.
func PutPosition(b *store.Batch, source string, p Position) {
	value := make([]byte, 0, positionSize)
	value = append(value, positionVersion)
	value = binary.BigEndian.AppendUint64(value, uint64(p.Next))
	b.Put(positionKey(source, p.Topic, p.Partition), value)
}

// ReadPosition returns the offset of the next record of a partition, and false
// when the storage has no position for it. A value it cannot read is an error:
// taken for no position, it would send the source to another place of the log.
func ReadPosition(ctx context.Context, s store.Store, source, topic string, partition int32) (next int64, found bool, err error) {
	value, found, err := s.Get(ctx, positionKey(source, topic, partition))
	if err == nil && found {
		next, err = decodePosition(value)
	}
	if err != nil {
		return 0, false, fmt.Errorf("read the position of source %s in topic %s, partition %d: %w", source, topic, partition, err)
	}
	return next, found, nil
}

func positionKey(source, topic string, partition int32) []byte {
	return store.Key(store.PrefixOffset, source, topic, strconv.Itoa(int(partition)))
}

func decodePosition(value []byte) (int64, error) {
	if len(value) != positionSize {
		return 0, fmt.Errorf("the value takes %d bytes, not %d", len(value), positionSize)
	}
	if value[0] != positionVersion {
		return 0, fmt.Errorf("the value has version %d, not %d", value[0], positionVersion)
	}
	next := binary.BigEndian.Uint64(value[1:])
	if next > math.MaxInt64 {
		return 0, fmt.Errorf("the offset %d is out of range", next)
	}
	return int64(next), nil
}
