package feature

import (
	"fmt"
	"slices"
	"time"

	"github.com/MoloF/unifraud/internal/config"
)

const (
	daySeconds = 24 * 60 * 60

	// autoBuckets is the most buckets a window has when the config does not
	// set their number.
	autoBuckets = 30
)

// roundWidths are the widths of a bucket in seconds a window up to 30 days
// chooses from.
var roundWidths = []int64{
	1, 5, 10, 30,
	60, 5 * 60, 10 * 60, 15 * 60, 30 * 60,
	3600, 2 * 3600, 6 * 3600, 12 * 3600,
	daySeconds,
}

// window is the ring of buckets of a feature. The zero window belongs to a
// feature without one.
type window struct {
	// all is a window of one bucket that never moves; it has no width.
	all bool
	// seconds is the length as the config sets it.
	seconds int64
	// width is the width of a bucket in seconds, count the number of
	// buckets.
	width int64
	count int64
}

// newWindow finds the width and the number of the buckets of a window. The
// check of the config has turned bad windows down already; the errors here
// keep a window that did not pass it from dividing by zero.
func newWindow(length config.Window, buckets int) (window, error) {
	if length.All {
		return window{all: true}, nil
	}
	seconds := int64(length.Length / time.Second)
	if seconds < 1 {
		return window{}, fmt.Errorf("window %s is shorter than a second", length.Length)
	}
	if buckets != 0 {
		count := int64(buckets)
		if count < 0 || seconds%count != 0 {
			return window{}, fmt.Errorf("window %s does not divide into %d buckets", length.Length, buckets)
		}
		return window{seconds: seconds, width: seconds / count, count: count}, nil
	}
	width := autoWidth(seconds)
	return window{seconds: seconds, width: width, count: divideUp(seconds, width)}, nil
}

// autoWidth is the smallest round width that covers the window with at most
// autoBuckets buckets; past the round widths it is a whole number of days.
func autoWidth(seconds int64) int64 {
	for _, width := range roundWidths {
		if divideUp(seconds, width) <= autoBuckets {
			return width
		}
	}
	return divideUp(seconds, autoBuckets*daySeconds) * daySeconds
}

func divideUp(a, b int64) int64 {
	return (a + b - 1) / b
}

// index is the bucket a moment falls into. Buckets are counted from the Unix
// epoch, so two keys have the same borders.
func (w window) index(moment time.Time) int64 {
	if w.all {
		return 0
	}
	// The division rounds down: a moment before the epoch belongs to the
	// bucket that starts before it.
	seconds := moment.Unix()
	index := seconds / w.width
	if seconds%w.width < 0 {
		index--
	}
	return index
}

// oldest is the first bucket the window covers at the moment now. An older
// one is out of the window.
func (w window) oldest(now time.Time) int64 {
	if w.all {
		return 0
	}
	return w.index(now) - w.count + 1
}

// Bucket is what a feature remembers of one bucket of its window. The
// aggregation decides which fields it uses, see Fields.
type Bucket struct {
	// Index is the number of the bucket from the Unix epoch.
	Index int64
	// Count is the number of what was folded: events, values or intervals.
	Count uint64
	// Total is the sum of the values or intervals; for min and max it is the
	// extreme value.
	Total float64
	// Squares is the sum of the squares.
	Squares float64
	// Values are the different values of the bucket in the ascending order
	// of their hashes, at most MaxValues.
	Values []ValueCount
}

// ValueCount is a value of a set, by its hash, and how many times it came.
type ValueCount struct {
	Hash  uint64
	Count uint64
}

// MaxValues is the most different values a bucket of distinct or entropy
// keeps.
const MaxValues = 128

// bucket returns the bucket of an index and makes an empty one in its place
// when there is none. Buckets stand in the ascending order of their indexes.
func (s *State) bucket(index int64) (found *Bucket, isNew bool) {
	// The bucket of an event is almost always the last one.
	place := len(s.Buckets)
	for place > 0 && s.Buckets[place-1].Index >= index {
		place--
	}
	if place < len(s.Buckets) && s.Buckets[place].Index == index {
		return &s.Buckets[place], false
	}
	s.Buckets = slices.Insert(s.Buckets, place, Bucket{Index: index})
	return &s.Buckets[place], true
}

// expire frees the buckets below the oldest one of the window.
func (s *State) expire(oldest int64) {
	stale := 0
	for stale < len(s.Buckets) && s.Buckets[stale].Index < oldest {
		stale++
	}
	if stale > 0 {
		s.Buckets = slices.Delete(s.Buckets, 0, stale)
	}
}

// live returns the buckets the window covers when the oldest of them is
// oldest.
func (s *State) live(oldest int64) []Bucket {
	first := 0
	for first < len(s.Buckets) && s.Buckets[first].Index < oldest {
		first++
	}
	return s.Buckets[first:]
}
