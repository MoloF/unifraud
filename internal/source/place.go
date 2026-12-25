package source

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// logBounds is what the brokers say about the log of a partition.
type logBounds struct {
	topicID kadm.TopicID
	// known tells that start and end are set.
	known bool
	// start is the offset of the first record, end the offset after the last
	// one.
	start int64
	end   int64
}

// place gives the partitions the group assigned their places. The client calls
// it before it reads them; a partition left out of the answer is not read. The
// offsets the client took from Kafka are not looked at.
//
// ctx is done when the group takes the partitions back.
func (s *session) place(ctx context.Context, assigned map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	saved, err := s.savedPositions(ctx, assigned)
	if err != nil {
		return nil, err
	}
	// The brokers may take their time, so they are asked without the lock.
	// The partitions have no place meanwhile, so their positions stay.
	bounds := s.listBounds(ctx, slices.Sorted(maps.Keys(assigned)))
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	placed := make(map[string]map[int32]kgo.Offset, len(assigned))
	for topic, partitions := range assigned {
		placed[topic] = make(map[int32]kgo.Offset, len(partitions))
		for number := range partitions {
			p := partition{topic, number}
			next, ok := s.choose(p, saved, bounds)
			if !ok {
				s.retryAt = time.Now().Add(s.source.placeRetry)
				continue
			}
			s.next[p] = next
			// Without an epoch the client takes the offset as it is.
			placed[topic][number] = kgo.NoResetOffset().At(next).WithEpoch(-1)
		}
	}
	s.news = true
	s.stopPoll()
	return placed, nil
}

// savedPositions reads the positions of the partitions from the storage and
// takes their places away: until they get new ones, neither a record nor a
// place of theirs is handed over, and nothing changes the positions read here.
func (s *session) savedPositions(ctx context.Context, assigned map[string]map[int32]kgo.Offset) (map[partition]int64, error) {
	// A batch that is out may hold records of these partitions; the lock is
	// free when it is written.
	s.mu.Lock()
	defer s.mu.Unlock()
	saved := make(map[partition]int64)
	for topic, partitions := range assigned {
		for number := range partitions {
			next, found, err := ReadPosition(ctx, s.source.store, s.source.name, topic, number)
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if err != nil {
				s.failure = err
				s.news = true
				s.stopPoll()
				return nil, err
			}
			p := partition{topic, number}
			delete(s.next, p)
			delete(s.starts, p)
			if found {
				saved[p] = next
			}
		}
	}
	return saved, nil
}

// choose returns the offset to read a partition from, and false when it cannot
// be told yet. saved are the positions of the storage.
func (s *session) choose(p partition, saved map[partition]int64, bounds map[partition]logBounds) (int64, bool) {
	stored, isStored := saved[p]
	if !isStored {
		stored = noPosition
	}
	// position is where the reading is to go on.
	position := stored
	chosen, isChosen := s.source.chosen[p]
	if isChosen && chosen.stored != stored {
		// The storage got a position after the choice, so somebody read the
		// partition further: the choice is out of date.
		delete(s.source.chosen, p)
		isChosen = false
	}
	if isChosen {
		// The place was not handed over, and the storage is as it was at
		// the choice. So the place holds, and what it was chosen over does
		// not: the end of the log is further by now, and a log that had
		// lost its end may have grown up to the saved position again, with
		// records nobody has read.
		position = chosen.next
	}
	hasPosition := isStored || isChosen

	log := bounds[p]
	var none kadm.TopicID
	before := s.source.topicIDs[p]
	recreated := before != none && log.topicID != none && before != log.topicID
	if !log.known {
		// With a position there is nothing to wait for: the reading tells
		// when the log does not have it.
		if !hasPosition || recreated {
			return 0, false
		}
		if isChosen {
			s.starts[p] = chosen
		}
		return position, true
	}
	if log.topicID != none {
		s.source.topicIDs[p] = log.topicID
	}
	if hasPosition && !recreated && log.start <= position && position <= log.end {
		if isChosen {
			s.starts[p] = chosen
		}
		return position, true
	}
	place := start{next: log.start, reset: hasPosition, stored: stored}
	if s.source.latest && !hasPosition {
		place.next = log.end
	}
	if place.reset {
		s.source.log.Write(slog.LevelWarn, "the log does not have the saved position, it is read from the beginning", 1,
			slog.String("topic", p.topic), slog.Int("partition", int(p.number)),
			slog.Int64("saved", position), slog.Int64("start", log.start), slog.Int64("end", log.end),
			slog.Bool("topic_recreated", recreated))
	}
	s.starts[p] = place
	s.source.chosen[p] = place
	return place.next, true
}

// listBounds asks the brokers for the IDs of topics and the bounds of their
// logs. A partition the brokers say nothing about is not in the answer or is
// not known there.
func (s *session) listBounds(ctx context.Context, topics []string) map[partition]logBounds {
	bounds := make(map[partition]logBounds)
	details := ask(ctx, s, s.admin.ListTopics, topics)
	var starts, ends kadm.ListedOffsets
	var asking sync.WaitGroup
	asking.Go(func() { starts = ask(ctx, s, s.admin.ListStartOffsets, topics) })
	asking.Go(func() { ends = ask(ctx, s, s.admin.ListEndOffsets, topics) })
	asking.Wait()
	for topic, detail := range details {
		for number := range detail.Partitions {
			first, hasFirst := starts.Lookup(topic, number)
			last, hasLast := ends.Lookup(topic, number)
			bounds[partition{topic, number}] = logBounds{
				topicID: detail.ID,
				known:   hasFirst && hasLast && first.Err == nil && last.Err == nil && first.Offset >= 0 && last.Offset >= 0,
				start:   first.Offset,
				end:     last.Offset,
			}
		}
	}
	return bounds
}

// ask puts one question about topics to the brokers. The answer may be partial
// beside an error, when one broker of several is down, and what it holds is
// good.
func ask[T any](ctx context.Context, s *session, question func(context.Context, ...string) (T, error), topics []string) T {
	ctx, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()
	answer, err := question(ctx, topics...)
	if err != nil {
		s.source.log.Write(slog.LevelWarn, "the bounds of the logs are not known", 1, slog.String("error", err.Error()))
	}
	return answer
}
