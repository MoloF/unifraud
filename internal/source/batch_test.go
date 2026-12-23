package source

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/route"
)

func TestBatch_deliver(t *testing.T) {
	broken := errors.New("broken")
	one := []route.Result{{Outcome: route.Skipped}}
	tests := []struct {
		name   string
		answer func(b *Batch)
		want   string
	}{
		{"ack", func(b *Batch) { b.Ack(one) }, ""},
		{"fail", func(b *Batch) { b.Fail(broken) }, "broken"},
		{"too few results", func(b *Batch) { b.Ack(nil) }, "0 results for 1 records"},
		{"the first answer holds", func(b *Batch) { b.Fail(broken); b.Ack(one) }, "broken"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := make(chan *Batch)
			// The answer comes from the goroutine that would wait here
			// if an answer blocked.
			go func() { tt.answer(<-out) }()
			results, err := newBatch("main", nil, make([]event.Record, 1)).deliver(context.Background(), out)
			if tt.want == "" {
				if err != nil || len(results) != 1 {
					t.Errorf("%d results, error %v", len(results), err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %v, want %q", err, tt.want)
			}
		})
	}
}

func TestBatch_deliverStopped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	out := make(chan *Batch)
	done := make(chan error, 1)
	go func() {
		_, err := newBatch("main", nil, nil).deliver(ctx, out)
		done <- err
	}()
	cancel()
	if err := <-done; !errors.Is(err, errNotTaken) {
		t.Errorf("error %v, want errNotTaken", err)
	}

	// A batch that is taken is brought to its end after the stop.
	ctx, cancel = context.WithCancel(context.Background())
	go func() {
		_, err := newBatch("main", nil, nil).deliver(ctx, out)
		done <- err
	}()
	b := <-out
	cancel()
	b.Ack(nil)
	if err := <-done; err != nil {
		t.Errorf("error %v, want none", err)
	}
}

// TestBatch_deliverNoAnswer has a handler that takes a batch and never answers:
// before the stop the source waits for it as long as it takes, and after the
// stop no longer than answerTimeout. The time is that of a bubble.
func TestBatch_deliverNoAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		out := make(chan *Batch)
		done := make(chan error, 1)
		go func() {
			_, err := newBatch("main", nil, nil).deliver(ctx, out)
			done <- err
		}()
		b := <-out
		time.Sleep(time.Hour)
		select {
		case err := <-done:
			t.Fatalf("the source did not wait for the handler: %v", err)
		default:
		}
		stopped := time.Now()
		cancel()
		if err := <-done; err == nil || errors.Is(err, errNotTaken) {
			t.Errorf("error %v, want one about the handler", err)
		}
		if took := time.Since(stopped); took != answerTimeout {
			t.Errorf("the source waited %v after the stop, want %v", took, answerTimeout)
		}
		// The answer that comes after all does not block the handler.
		b.Ack(nil)
	})
}

func TestSparseLog_write(t *testing.T) {
	var out logBuffer
	now := &clock{now: time.Unix(1772529300, 0)}
	log := newSparseLog(newLog(&out), now.Now)
	for range 1000 {
		log.write(slog.LevelWarn, "first", 2)
	}
	log.write(slog.LevelWarn, "second", 1)
	now.add(logEvery - time.Nanosecond)
	log.write(slog.LevelWarn, "first", 2)
	if got := out.lines("first"); len(got) != 1 || !strings.Contains(got[0], `"count":2`) {
		t.Errorf("lines of the first kind: %v", got)
	}
	if got := out.lines("second"); len(got) != 1 {
		t.Errorf("lines of the second kind: %v", got)
	}
	now.add(time.Nanosecond)
	log.write(slog.LevelWarn, "first", 2)
	// 999 times 2, 2 and 2 are held back since the first line.
	if got := out.lines("first"); len(got) != 2 || !strings.Contains(got[1], `"count":2002`) {
		t.Errorf("lines of the first kind: %v", got)
	}
}
