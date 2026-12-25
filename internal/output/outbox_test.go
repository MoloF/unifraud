package output

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

func keysOf(output string, numbers ...uint64) []string {
	keys := make([]string, 0, len(numbers))
	for _, number := range numbers {
		keys = append(keys, string(entryKey(output, number)))
	}
	return keys
}

func (p *place) checkKeys(want ...string) {
	p.t.Helper()
	if got := slices.Sorted(maps.Keys(p.entries())); !slices.Equal(got, want) {
		p.t.Fatalf("the keys of the queues\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// TestOutbox_open starts over the queues that the process before has left: some
// messages are delivered, some are not.
func TestOutbox_open(t *testing.T) {
	s := newProbe(t, store.Budget{})
	p := openPlace(t, s)
	p.put("a", 5)
	p.clock.add(time.Minute)
	p.put("b", 1)
	p.put("a", 1)
	first := p.box.queue("a")
	first.release()
	pack, err := first.read(context.Background(), 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.delete(context.Background(), pack, len(pack)); err != nil {
		t.Fatal(err)
	}
	p.clock.add(time.Minute)

	s.set(func(s *probe) { s.calls = nil })
	p.reopen()
	// Nobody may send before the storage has said that it will keep what the
	// walk has shown.
	if calls := s.made(); !slices.Equal(calls, []string{"scan", "sync"}) {
		t.Errorf("the start did %v, want one walk and one sync after it", calls)
	}
	p.box.Follow([]config.Output{{Name: "a"}, {Name: "b"}, {Name: "new"}})
	want := map[string]Counts{"a": {Depth: 4, OldestAge: 2 * time.Minute}, "b": {Depth: 1, OldestAge: time.Minute}, "new": {}}
	if got := p.box.Counts(); !maps.Equal(got, want) {
		t.Errorf("the counts are %v, want %v", got, want)
	}
	// What was there at the start goes out without waiting for a new message.
	if pack, err := p.box.queue("a").read(context.Background(), 10); err != nil || len(pack) != 4 || pack[0].Number != 3 {
		t.Errorf("the relay reads %d messages, error %v, want 4", len(pack), err)
	}
	p.put("a", 1)
	p.put("new", 1)
	p.checkKeys(slices.Concat(keysOf("a", 3, 4, 5, 6, 7), keysOf("b", 1), keysOf("new", 1))...)
}

// TestOutbox_openFails has the starts that must not go on.
func TestOutbox_openFails(t *testing.T) {
	disk := errors.New("the disk is gone")
	put := func(key, value string) func(t *testing.T, p *probe) {
		return func(t *testing.T, p *probe) {
			batch := store.NewBatch()
			batch.Put([]byte(key), []byte(value))
			if err := p.Store.Apply(context.Background(), batch); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, test := range map[string]struct {
		prepare func(t *testing.T, p *probe)
		want    string
	}{
		"walk":             {func(_ *testing.T, p *probe) { p.onScan = func() error { return disk } }, disk.Error()},
		"sync":             {func(_ *testing.T, p *probe) { p.onSync = func() error { return disk } }, disk.Error()},
		"key of no queue":  {put("x/results/42", "{}\n{}"), "x/results/42"},
		"head of no value": {put("x/results/00000000000000000042", "secret"), "x/results/00000000000000000042"},
	} {
		t.Run(name, func(t *testing.T) {
			s := newProbe(t, store.Budget{})
			test.prepare(t, s)
			p := &place{t: t, store: s, log: &logBuffer{}, clock: newClock()}
			_, err := Open(context.Background(), p.options())
			if err == nil || !strings.Contains(err.Error(), test.want) || strings.Contains(err.Error(), "secret") {
				t.Errorf("the error is %v, want one that names %q and cites no value", err, test.want)
			}
		})
	}
}

// TestOutbox_foreignBatch puts messages of the other kinds into a transaction
// that is not the loop's own work with events: they are in the storage together
// with what is beside them in the transaction, or not at all.
func TestOutbox_foreignBatch(t *testing.T) {
	s := newProbe(t, store.Budget{})
	p := openPlace(t, s)
	outputs := []config.Output{{Name: "all"}, {Name: "cases", Kinds: []string{KindCase}}, {Name: "decisions", Kinds: []string{KindDecision}}}
	p.box.Follow(outputs)
	relay, to := p.relay("all", nil), &receiver{}
	relay.sender = to

	opened, ruled := openCase(), verdict()
	apply := func() error {
		batch := store.NewBatch()
		batch.Put([]byte("k/beside"), []byte("1"))
		writes := p.box.Writes(batch)
		body, err := opened.Append(nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := writes.Put(p.box.Targets(outputs, KindCase, opened.Pipeline), opened.ID, opened.Entity.ID, body); err != nil {
			t.Fatal(err)
		}
		if body, err = ruled.Append(nil); err != nil {
			t.Fatal(err)
		}
		if err := writes.Put(p.box.Targets(outputs, KindVerdict, ruled.Pipeline), ruled.ID, ruled.Entity.ID, body); err != nil {
			t.Fatal(err)
		}
		if err := s.Apply(context.Background(), batch); err != nil {
			return err
		}
		writes.Applied()
		return nil
	}
	written := func() bool {
		_, found, err := s.Get(context.Background(), []byte("k/beside"))
		if err != nil {
			t.Fatal(err)
		}
		return found
	}

	disk := errors.New("the disk is gone")
	s.set(func(s *probe) { s.onApply = func(*store.Batch) error { return disk } })
	if err := apply(); !errors.Is(err, disk) {
		t.Fatalf("the refused transaction returned %v", err)
	}
	p.checkKeys()
	p.box.Release()
	if written() || p.depth("all") != 0 {
		t.Fatal("a refused transaction has left something")
	}

	s.set(func(s *probe) { s.onApply = nil })
	if err := apply(); err != nil {
		t.Fatal(err)
	}
	// The refused transaction has taken no numbers.
	p.checkKeys(slices.Concat(keysOf("all", 1, 2), keysOf("cases", 1))...)
	if !written() {
		t.Fatal("the key beside the messages is not written")
	}
	if pack, err := relay.queue.read(context.Background(), 10); err != nil || len(pack) != 0 {
		t.Fatalf("before the release the relay reads %d messages, error %v", len(pack), err)
	}
	work := start(t, relay)
	p.box.Release()
	waitFor(t, "delivery", func() bool { return p.depth("all") == 0 })
	work.stop()
	got := to.received()
	if len(got) != 2 || got[0].ID != opened.ID || got[1].ID != ruled.ID {
		t.Fatalf("the output has %d messages: %+v", len(got), got)
	}
	for i, file := range []string{"case_open.json", "verdict.json"} {
		want, err := os.ReadFile("testdata/" + file)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got[i].Body, want) {
			t.Errorf("the output has got\n%s\nwant\n%s", got[i].Body, want)
		}
	}
}

// TestOutbox_refusedTransaction has a queue with messages, and a transaction
// behind them that the storage refuses. Whoever gathers it tells Applied nothing
// then, and the queue is as before: its depth, its age, its border and the
// numbers of the transactions that follow.
func TestOutbox_refusedTransaction(t *testing.T) {
	disk := errors.New("the disk is gone")
	s := newProbe(t, store.Budget{})
	p := openPlace(t, s)
	outputs := []config.Output{{Name: "a"}, {Name: "new"}}
	p.box.Follow(outputs)
	p.put("a", 2)
	p.clock.add(time.Minute)
	want := map[string]Counts{"a": {Depth: 2, OldestAge: time.Minute}, "new": {}}
	apply := func() error {
		batch := store.NewBatch()
		writes := p.box.Writes(batch)
		for n := range 3 {
			if err := writes.Put(p.box.Targets(outputs, KindDecision, "p"), idOf(n), "u-42", []byte(bodyOf(n))); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Apply(context.Background(), batch); err != nil {
			return err
		}
		writes.Applied()
		return nil
	}
	s.set(func(s *probe) { s.onApply = func(*store.Batch) error { return disk } })
	for range 2 {
		if err := apply(); !errors.Is(err, disk) {
			t.Fatalf("the refused transaction returned %v", err)
		}
		if got := p.box.Counts(); !maps.Equal(got, want) {
			t.Errorf("after a refused transaction the counts are %v, want %v", got, want)
		}
	}
	p.box.Release()
	if pack, err := p.box.queue("a").read(context.Background(), 10); err != nil || len(pack) != 2 {
		t.Errorf("the relay reads %d messages, error %v, want 2", len(pack), err)
	}
	s.set(func(s *probe) { s.onApply = nil })
	if err := apply(); err != nil {
		t.Fatal(err)
	}
	p.checkKeys(slices.Concat(keysOf("a", 1, 2, 3, 4, 5), keysOf("new", 1, 2, 3))...)
	want = map[string]Counts{"a": {Depth: 5, OldestAge: time.Minute}, "new": {Depth: 3}}
	if got := p.box.Counts(); !maps.Equal(got, want) {
		t.Errorf("the counts are %v, want %v", got, want)
	}
}

func TestOutbox_targets(t *testing.T) {
	p := openPlace(t, newProbe(t, store.Budget{}))
	outputs := []config.Output{
		{Name: "all"},
		{Name: "verdicts", Kinds: []string{KindVerdict}},
		{Name: "one", Pipelines: []string{"a"}},
		{Name: "both", Kinds: []string{KindDecision, KindCase}, Pipelines: []string{"a", "b"}},
	}
	for _, test := range []struct {
		kind, pipeline string
		want           []string
	}{
		{KindDecision, "a", []string{"all", "one", "both"}},
		{KindDecision, "b", []string{"all", "both"}},
		{KindDecision, "c", []string{"all"}},
		{KindVerdict, "a", []string{"all", "verdicts", "one"}},
		{KindVerdict, "c", []string{"all", "verdicts"}},
		{KindCase, "b", []string{"all", "both"}},
	} {
		var got []string
		for _, q := range p.box.Targets(outputs, test.kind, test.pipeline) {
			got = append(got, q.name)
		}
		if !slices.Equal(got, test.want) {
			t.Errorf("%s of %s goes to %v, want %v", test.kind, test.pipeline, got, test.want)
		}
	}
	if targets := p.box.Targets(nil, KindDecision, "a"); len(targets) != 0 {
		t.Errorf("without outputs there are %d targets", len(targets))
	}
}

// TestOutbox_follow takes an output out of the config and puts it back. The log
// hears of what waits without an output, once for every time it is lost.
func TestOutbox_follow(t *testing.T) {
	const text = "messages wait for an output that is not in the config"
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.put("lost", 3)
	p.put("kept", 1)
	kept, lost := config.Output{Name: "kept"}, config.Output{Name: "lost"}
	for i, step := range []struct {
		outputs []config.Output
		lines   int
	}{
		{[]config.Output{kept, lost}, 0},
		{[]config.Output{kept}, 1},
		// Another reload tells nothing new.
		{[]config.Output{kept}, 1},
		{[]config.Output{kept, lost}, 1},
		{[]config.Output{kept}, 2},
	} {
		p.box.Follow(step.outputs)
		if got := p.log.lines(text); len(got) != step.lines {
			t.Fatalf("after step %d the log has %d lines, want %d: %v", i, len(got), step.lines, got)
		}
		_, counted := p.box.Counts()["lost"]
		if want := len(step.outputs) == 2; counted != want {
			t.Fatalf("after step %d the output is counted: %v, want %v", i, counted, want)
		}
	}
	for _, line := range p.log.lines(text) {
		if !strings.Contains(line, `"level":"WARN"`) || !strings.Contains(line, `"output":"lost","messages":3`) {
			t.Errorf("the line is %s", line)
		}
	}

	// A new process says it once more, and an empty queue is not worth a line.
	p.log = &logBuffer{}
	p.reopen()
	p.box.Follow([]config.Output{kept, {Name: "empty"}})
	p.box.Follow([]config.Output{kept})
	if got := p.log.lines(text); len(got) != 1 || !strings.Contains(got[0], `"output":"lost","messages":3`) {
		t.Errorf("after the restart the log has %v", got)
	}
}

// TestOutbox_counts follows a queue with a clock the test moves.
func TestOutbox_counts(t *testing.T) {
	p := openPlace(t, newProbe(t, store.Budget{}))
	p.box.Follow([]config.Output{{Name: "a"}})
	check := func(what string, want Counts) {
		t.Helper()
		if got := p.box.Counts()["a"]; got != want {
			t.Errorf("%s the counts are %+v, want %+v", what, got, want)
		}
	}
	q := p.box.queue("a")
	take := func(limit, delivered int) {
		t.Helper()
		pack, err := q.read(context.Background(), limit)
		if err != nil || len(pack) < delivered {
			t.Fatalf("read %d messages, error %v", len(pack), err)
		}
		if err := q.delete(context.Background(), pack, delivered); err != nil {
			t.Fatal(err)
		}
	}
	check("empty", Counts{})
	p.deliver("a", 2)
	check("at once", Counts{Depth: 2})
	p.clock.add(time.Minute)
	p.deliver("a", 1)
	check("in a minute", Counts{Depth: 3, OldestAge: time.Minute})
	// Without any work of the relay the age grows.
	p.clock.add(time.Hour)
	check("in an hour", Counts{Depth: 3, OldestAge: time.Hour + time.Minute})
	take(10, 1)
	check("without the first", Counts{Depth: 2, OldestAge: time.Hour + time.Minute})
	take(10, 1)
	check("without the second", Counts{Depth: 1, OldestAge: time.Hour})
	take(1, 1)
	check("empty again", Counts{})
	p.deliver("a", 1)
	check("with a new message", Counts{Depth: 1})
	// The clock of a server may go back.
	p.clock.add(-time.Hour)
	check("with the clock back", Counts{Depth: 1})
}
