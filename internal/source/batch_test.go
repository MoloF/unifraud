package source

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/route"
)

func TestBatch_deliver(t *testing.T) {
	broken := errors.New("broken")
	one := []Result{{Outcome: route.Skipped}}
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
			results, err := NewBatch("main", nil, make([]event.Record, 1)).Deliver(context.Background(), out)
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
		_, err := NewBatch("main", nil, nil).Deliver(ctx, out)
		done <- err
	}()
	cancel()
	if err := <-done; !errors.Is(err, ErrNotTaken) {
		t.Errorf("error %v, want ErrNotTaken", err)
	}

	// A batch that is taken is brought to its end after the stop.
	ctx, cancel = context.WithCancel(context.Background())
	go func() {
		_, err := NewBatch("main", nil, nil).Deliver(ctx, out)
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
			_, err := NewBatch("main", nil, nil).Deliver(ctx, out)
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
		if err := <-done; err == nil || errors.Is(err, ErrNotTaken) {
			t.Errorf("error %v, want one about the handler", err)
		}
		if took := time.Since(stopped); took != answerTimeout {
			t.Errorf("the source waited %v after the stop, want %v", took, answerTimeout)
		}
		// The answer that comes after all does not block the handler.
		b.Ack(nil)
	})
}

// TestBatch_take has a source that stops after it has handed a batch over: the
// handler learns of it from Take, and the source learns that nothing of the
// batch is written.
func TestBatch_take(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := make(chan *Batch)
	done := make(chan error, 1)
	deliver := func() {
		_, err := NewBatch("main", nil, nil).Deliver(ctx, out)
		done <- err
	}
	go deliver()
	b := <-out
	if !b.Take() {
		t.Error("a batch of a source at work is not taken")
	}
	b.Ack(nil)
	if err := <-done; err != nil {
		t.Errorf("error %v, want none", err)
	}

	go deliver()
	b = <-out
	cancel()
	if b.Take() {
		t.Error("a batch of a stopped source is taken")
	}
	if err := <-done; !errors.Is(err, ErrNotTaken) {
		t.Errorf("error %v, want ErrNotTaken", err)
	}
}

// TestBatch_lateDecisions has a handler that goes on with a batch after the
// source gave up waiting for it: the source does not touch what the handler
// still writes. The race detector is what makes this a check.
func TestBatch_lateDecisions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ingest := NewIngest(0, Options{Store: newMemory(t), MaxBatch: 10, Log: newLog(&logBuffer{}), Now: time.Now})
		ctx, cancel := context.WithCancel(t.Context())
		out := make(chan *Batch)
		ended := make(chan error, 1)
		go func() { ended <- ingest.Run(ctx, out) }()
		answer := httptest.NewRecorder()
		served := make(chan struct{})
		go func() {
			defer close(served)
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/?sync=1", strings.NewReader(`{}`))
			r.SetPathValue("topic", "t")
			ingest.ServeHTTP(answer, r)
		}()
		b := <-out
		if !b.Take() || !b.Wants(0) {
			t.Fatal("the batch is not taken or wants no decisions")
		}
		cancel()
		stop := make(chan struct{})
		written := make(chan struct{})
		go func() {
			defer close(written)
			for {
				select {
				case <-stop:
					b.Ack([]Result{{Outcome: route.Processed}})
					return
				case <-time.After(time.Second):
					b.Decided(0, []byte(`{}`))
				}
			}
		}()
		if err := <-ended; err == nil || !strings.Contains(err.Error(), "no answer") {
			t.Errorf("the source returned %v", err)
		}
		<-served
		if answer.Code != http.StatusServiceUnavailable {
			t.Errorf("answer %d %s, want 503", answer.Code, answer.Body)
		}
		close(stop)
		<-written
	})
}

func TestSparseLog_write(t *testing.T) {
	var out logBuffer
	now := &clock{now: time.Unix(1772529300, 0)}
	log := NewSparseLog(newLog(&out), now.Now)
	for range 1000 {
		log.Write(slog.LevelWarn, "first", 2)
	}
	log.Write(slog.LevelWarn, "second", 1)
	now.add(logEvery - time.Nanosecond)
	log.Write(slog.LevelWarn, "first", 2)
	if got := out.lines("first"); len(got) != 1 || !strings.Contains(got[0], `"count":2`) {
		t.Errorf("lines of the first kind: %v", got)
	}
	if got := out.lines("second"); len(got) != 1 {
		t.Errorf("lines of the second kind: %v", got)
	}
	now.add(time.Nanosecond)
	log.Write(slog.LevelWarn, "first", 2)
	// 999 times 2, 2 and 2 are held back since the first line.
	if got := out.lines("first"); len(got) != 2 || !strings.Contains(got[1], `"count":2002`) {
		t.Errorf("lines of the first kind: %v", got)
	}
}
