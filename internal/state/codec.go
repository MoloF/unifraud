package state

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/feature"
)

// version is the first byte of a value. The layout behind it is fixed by the
// decision record the package names: values outlive the process, so any change
// of the bytes, of the hash of an event too, takes a new version and a rule
// for the values of the old one.
const version = 1

// Tags of the types of attributes.
const (
	tagInt    = 1
	tagFloat  = 2
	tagString = 3
	tagBool   = 4
)

// The least bytes an element of a list takes. A count is compared with the
// rest of the input through them before memory is taken for the list.
const (
	minFeatureSize = 9
	minEntrySize   = 4
	minAttrSize    = 3
	minBucketSize  = 1
	minValueSize   = 9
	hashSize       = 8
)

const nanosecondsInSecond = 1_000_000_000

// encode writes the state of a key. The slice it returns is new and is never
// written again.
func (p *Pipeline) encode(state *State, sizeHint int) []byte {
	out := make([]byte, 0, sizeHint)
	out = append(out, version)
	out = binary.AppendUvarint(out, state.Count)
	out = appendTime(out, state.FirstSeen)
	out = appendTime(out, state.LastSeen)

	infos := p.features.States()
	out = binary.AppendUvarint(out, uint64(len(infos)))
	for i := range infos {
		out = append(out, infos[i].Definition[:]...)
		out = appendFeature(out, &state.Features[i], infos[i].Fields)
	}

	out = binary.AppendUvarint(out, uint64(len(state.History)))
	for i := range state.History {
		entry := &state.History[i]
		out = appendTime(out, entry.Time)
		out = appendText(out, entry.Type)
		out = binary.AppendUvarint(out, uint64(len(entry.Attrs)))
		for _, attr := range entry.Attrs {
			out = appendText(out, attr.Name)
			out = appendAttrValue(out, attr.Value)
		}
	}

	out = binary.AppendUvarint(out, uint64(len(state.Dedup)))
	for _, hash := range state.Dedup {
		out = binary.LittleEndian.AppendUint64(out, hash)
	}
	return out
}

func appendTime(out []byte, moment time.Time) []byte {
	out = binary.AppendVarint(out, moment.Unix())
	return binary.AppendUvarint(out, uint64(moment.Nanosecond()))
}

func appendText(out []byte, text string) []byte {
	out = binary.AppendUvarint(out, uint64(len(text)))
	return append(out, text...)
}

func appendFloat(out []byte, number float64) []byte {
	return binary.LittleEndian.AppendUint64(out, math.Float64bits(number))
}

// appendAttrValue writes an attribute of the history; compact lets no other
// types into it.
func appendAttrValue(out []byte, value any) []byte {
	switch v := value.(type) {
	case int64:
		return binary.AppendVarint(append(out, tagInt), v)
	case float64:
		return appendFloat(append(out, tagFloat), v)
	case string:
		return appendText(append(out, tagString), v)
	case bool:
		if v {
			return append(out, tagBool, 1)
		}
	}
	return append(out, tagBool, 0)
}

// appendFeature writes the length of the data of a feature and the data. The
// length is known only after the data, so the data is written first and moved
// to make room for it.
func appendFeature(out []byte, state *feature.State, fields feature.Fields) []byte {
	start := len(out)
	out = appendFeatureData(out, state, fields)
	length := len(out) - start
	var prefix [binary.MaxVarintLen64]byte
	size := binary.PutUvarint(prefix[:], uint64(length))
	out = append(out, prefix[:size]...)
	copy(out[start+size:], out[start:start+length])
	copy(out[start:], prefix[:size])
	return out
}

func appendFeatureData(out []byte, state *feature.State, fields feature.Fields) []byte {
	if fields.Time && !state.Seen {
		out = append(out, 0)
	} else if fields.Time {
		out = appendTime(append(out, 1), state.Time)
		if fields.Number {
			out = appendFloat(out, state.Number)
		}
	}
	if !fields.Buckets {
		return out
	}
	out = binary.AppendUvarint(out, uint64(len(state.Buckets)))
	for i := range state.Buckets {
		bucket := &state.Buckets[i]
		out = binary.AppendVarint(out, bucket.Index)
		if fields.Count {
			out = binary.AppendUvarint(out, bucket.Count)
		}
		if fields.Total {
			out = appendFloat(out, bucket.Total)
		}
		if fields.Squares {
			out = appendFloat(out, bucket.Squares)
		}
		if fields.Values {
			out = binary.AppendUvarint(out, uint64(len(bucket.Values)))
			for _, value := range bucket.Values {
				out = binary.LittleEndian.AppendUint64(out, value.Hash)
				out = binary.AppendUvarint(out, value.Count)
			}
		}
	}
	return out
}

// decode reads the state of a key and brings it to the config of the
// pipeline: a feature finds its state by the hash of its definition, the
// states of other definitions are dropped, and history and dedup keep their
// newest items. A value that is not exactly one state is an error. The limits
// it is held to are those of any config, not of this one: the value may come
// from a time of longer rings. An error never quotes the data of an event.
func (p *Pipeline) decode(value []byte) (*State, error) {
	in := &input{rest: value}
	if got := in.byte(); in.err == nil && got != version {
		return nil, fmt.Errorf("unknown version %d of the state", got)
	}
	state := p.newState()
	state.Count = in.uvarint()
	state.FirstSeen = in.time()
	state.LastSeen = in.time()
	if err := p.decodeFeatures(in, state); err != nil {
		return nil, err
	}

	entries := in.count(minEntrySize, config.MaxHistory)
	state.History = makeList[Entry](min(entries, p.history))
	for i := 0; i < entries && in.err == nil; i++ {
		// An entry over the length of the history is read and not kept.
		if entry := in.entry(); entries-i <= p.history {
			state.History = append(state.History, entry)
		}
	}
	hashes := in.count(hashSize, config.MaxDedup)
	state.Dedup = makeList[uint64](min(hashes, p.dedup))
	for i := 0; i < hashes && in.err == nil; i++ {
		if hash := in.uint64(); hashes-i <= p.dedup {
			state.Dedup = append(state.Dedup, hash)
		}
	}
	if err := in.finish(); err != nil {
		return nil, err
	}
	return state, nil
}

// makeList returns an empty list with room for its elements; a list without
// elements is nil, as in a state that never had them.
func makeList[T any](count int) []T {
	if count == 0 {
		return nil
	}
	return make([]T, 0, count)
}

func (p *Pipeline) decodeFeatures(in *input, state *State) error {
	infos := p.features.States()
	count := in.count(minFeatureSize, config.MaxFeatures)
	seen := make(map[feature.DefinitionHash]bool, count)
	for i := 0; i < count && in.err == nil; i++ {
		var definition feature.DefinitionHash
		copy(definition[:], in.bytes(len(definition)))
		data := &input{rest: in.bytes(in.length())}
		place, known := p.places[definition]
		if in.err != nil {
			break
		}
		if seen[definition] {
			return fmt.Errorf("the state of feature %x is there twice", definition)
		}
		seen[definition] = true
		if !known {
			continue
		}
		state.Features[place] = data.feature(infos[place], state.LastSeen)
		if err := data.finish(); err != nil {
			return fmt.Errorf("the state of feature %x: %w", definition, err)
		}
	}
	return nil
}

// input reads the bytes of a state. After the first error every read gives
// zero and finish returns the error, so the readers look like the layout.
type input struct {
	rest []byte
	err  error
}

var (
	errTruncated = errors.New("the value is cut short")
	errEmpty     = errors.New("a bucket holds nothing")
	errExtra     = errors.New("the value has extra bytes at the end")
)

func (in *input) fail(err error) {
	if in.err == nil {
		in.err = err
	}
	in.rest = nil
}

// finish returns the first error of the reads, and an error when something is
// left after them.
func (in *input) finish() error {
	if in.err == nil && len(in.rest) > 0 {
		in.err = errExtra
	}
	return in.err
}

// bytes returns the next bytes without a copy.
func (in *input) bytes(length int) []byte {
	if length > len(in.rest) {
		in.fail(errTruncated)
		return nil
	}
	head := in.rest[:length]
	in.rest = in.rest[length:]
	return head
}

func (in *input) byte() byte {
	if head := in.bytes(1); len(head) == 1 {
		return head[0]
	}
	return 0
}

func (in *input) uint64() uint64 {
	if head := in.bytes(8); len(head) == 8 {
		return binary.LittleEndian.Uint64(head)
	}
	return 0
}

func (in *input) float() float64 {
	return math.Float64frombits(in.uint64())
}

func (in *input) uvarint() uint64 {
	number, size := binary.Uvarint(in.rest)
	return advance(in, number, size)
}

func (in *input) varint() int64 {
	number, size := binary.Varint(in.rest)
	return advance(in, number, size)
}

// advance steps over a varint by the size encoding/binary gave: 0 for a
// number that is cut short, less for one that does not fit 64 bits.
func advance[T int64 | uint64](in *input, number T, size int) T {
	switch {
	case size > 0:
		in.rest = in.rest[size:]
		return number
	case size == 0:
		in.fail(errTruncated)
	default:
		in.fail(errors.New("a number does not fit 64 bits"))
	}
	return 0
}

// count reads the number of the elements of a list, each of which takes at
// least size bytes. A number over the limit of the list or over what the rest
// of the input can hold is an error before memory is taken for the list.
func (in *input) count(size, limit int) int {
	count := in.uvarint()
	switch {
	case count > uint64(limit):
		in.fail(fmt.Errorf("a list has %d elements, the limit is %d", count, limit))
	case count > uint64(len(in.rest)/size):
		in.fail(errTruncated)
	default:
		return int(count)
	}
	return 0
}

// length reads the number of the bytes that follow.
func (in *input) length() int {
	length := in.uvarint()
	if length > uint64(len(in.rest)) {
		in.fail(errTruncated)
		return 0
	}
	return int(length)
}

// flag reads a byte that is 0 or 1.
func (in *input) flag() bool {
	flag := in.byte()
	if flag > 1 {
		in.fail(fmt.Errorf("a flag is %d, not 0 or 1", flag))
	}
	return flag == 1
}

// positive reads a count of what a bucket holds. An empty bucket is never
// written, so there is no zero.
func (in *input) positive() uint64 {
	count := in.uvarint()
	if count == 0 {
		in.fail(errEmpty)
	}
	return count
}

func (in *input) text() string {
	return string(in.bytes(in.length()))
}

func (in *input) time() time.Time {
	seconds, nanoseconds := in.varint(), in.uvarint()
	if nanoseconds >= nanosecondsInSecond {
		in.fail(errors.New("a time has more nanoseconds than a second"))
		return time.Time{}
	}
	return time.Unix(seconds, int64(nanoseconds)).UTC()
}

func (in *input) entry() Entry {
	entry := Entry{Time: in.time(), Type: in.text()}
	count := in.count(minAttrSize, maxAttrs)
	entry.Attrs = makeList[Attr](count)
	for i := 0; i < count && in.err == nil; i++ {
		attr := Attr{Name: in.text(), Value: in.attrValue()}
		if i > 0 && attr.Name <= entry.Attrs[i-1].Name {
			in.fail(errors.New("the attributes of an event are out of order"))
		}
		entry.Attrs = append(entry.Attrs, attr)
	}
	return entry
}

func (in *input) attrValue() any {
	switch tag := in.byte(); tag {
	case tagInt:
		return in.varint()
	case tagFloat:
		return in.float()
	case tagString:
		text := in.text()
		if len(text) > maxAttrText {
			in.fail(fmt.Errorf("a string attribute has %d bytes, the limit is %d", len(text), maxAttrText))
		}
		return text
	case tagBool:
		return in.flag()
	default:
		in.fail(fmt.Errorf("unknown type %d of an attribute", tag))
		return nil
	}
}

// feature reads the data of a feature. What the features rely on is checked:
// buckets stand in their order inside the window at the last moment of the key,
// and values in the order of their hashes.
func (in *input) feature(info feature.StateInfo, lastSeen time.Time) feature.State {
	var state feature.State
	if info.Fields.Time {
		if state.Seen = in.flag(); state.Seen {
			state.Time = in.time()
			if info.Fields.Number {
				state.Number = in.float()
			}
		}
	}
	if !info.Fields.Buckets {
		return state
	}
	oldest, newest := info.Bounds(lastSeen)
	count := in.count(minBucketSize, int(newest-oldest+1))
	state.Buckets = makeList[feature.Bucket](count)
	for i := 0; i < count && in.err == nil; i++ {
		bucket := in.bucket(info.Fields)
		if i > 0 && bucket.Index <= state.Buckets[i-1].Index {
			in.fail(errors.New("the buckets are out of order"))
		}
		if bucket.Index < oldest || bucket.Index > newest {
			in.fail(errors.New("a bucket is out of the window"))
		}
		state.Buckets = append(state.Buckets, bucket)
	}
	return state
}

func (in *input) bucket(fields feature.Fields) feature.Bucket {
	bucket := feature.Bucket{Index: in.varint()}
	if fields.Count {
		bucket.Count = in.positive()
	}
	if fields.Total {
		bucket.Total = in.float()
	}
	if fields.Squares {
		bucket.Squares = in.float()
	}
	if !fields.Values {
		return bucket
	}
	count := in.count(minValueSize, feature.MaxValues)
	if count == 0 {
		in.fail(errEmpty)
	}
	bucket.Values = makeList[feature.ValueCount](count)
	for i := 0; i < count && in.err == nil; i++ {
		value := feature.ValueCount{Hash: in.uint64(), Count: in.positive()}
		if i > 0 && value.Hash <= bucket.Values[i-1].Hash {
			in.fail(errors.New("the values of a set are out of order"))
		}
		bucket.Values = append(bucket.Values, value)
	}
	return bucket
}
