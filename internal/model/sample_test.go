package model

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/store"
)

// textOf is a row for a comparison: what is known, the key and the vector.
func textOf(row *Row) string {
	known := "?"
	if row.Labeled {
		known = labelText(row.Positive)
	}
	return fmt.Sprintf("%s %s %v", known, row.Key, row.Vector)
}

func readAll(ctx context.Context, b *bench) (rows []string, skipped int64, err error) {
	skipped, err = ReadSamples(ctx, b.store, b.pipeline(), func(row *Row) error {
		rows = append(rows, textOf(row))
		return nil
	})
	return rows, skipped, err
}

func TestReadSamples(t *testing.T) {
	b := newBench(t, withReservoir(t, 100))
	b.decide(
		Decided{Time: start, Key: "u-1", EventType: "orders.created", Vector: []float64{1, 10}},
		Decided{Time: start.Add(-time.Hour), Key: "u-2", Vector: []float64{2, 20}},
	)
	// The snapshot of u-1 was made with 1 and that of u-3 with 0; both were corrected
	// later. u-1 has two of them, and the older one comes first.
	b.snapshot("u-1", start, 1, []float64{1, 11}, hashA)
	b.snapshot("u-1", start.Add(-time.Minute), 1, []float64{1, 12}, hashA)
	b.snapshot("u/3", start, 0, []float64{3, 30}, hashA)
	b.snapshot("u-4", start, 0, []float64{4}, hashB)
	b.snapshot("u-5", time.UnixMilli(-1000), 0, []float64{5, 50}, hashA)
	b.truth("u-1", 0)
	b.truth("u/3", 1)
	b.truth("u-5", 0)
	// Neither another label nor another pipeline is any of its business.
	b.put([]byte("v/user-orders/l/marked2/1/000000000001/u-9"), "rubbish")
	b.put([]byte("v/user-orders2/r/0000000001"), "rubbish")

	rows, skipped, err := readAll(t.Context(), b)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"0 u-5 [5 50]", "1 u/3 [3 30]", "0 u-1 [1 12]", "0 u-1 [1 11]", "? u-1 [1 10]", "? u-2 [2 20]"}
	if !slices.Equal(rows, want) || skipped != 1 {
		t.Errorf("the rows are\n%q and %d skipped, want\n%q and 1", rows, skipped, want)
	}

	p := *b.pipeline()
	p.Label = ""
	b.follow(p)
	if rows, skipped, err = readAll(t.Context(), b); err != nil || !slices.Equal(rows, want[4:]) || skipped != 0 {
		t.Errorf("without a label the rows are %q, %d skipped and the error %v, want the reservoir", rows, skipped, err)
	}
}

// The rows take several pages, and the walk of the storage is over while they are
// visited: the visit writes into it.
func TestReadSamples_pages(t *testing.T) {
	b := newBench(t, withReservoir(t, 5000))
	long := strings.Repeat("x", 600)
	decisions := stream(4000)
	for i := range decisions {
		decisions[i].Key = fmt.Sprintf("%s-%d", long, i)
	}
	b.decide(decisions...)
	next := 0
	_, err := ReadSamples(t.Context(), b.store, b.pipeline(), func(row *Row) error {
		if want := decisions[next].Key; row.Key != want {
			t.Fatalf("row %d is of another decision", next)
		}
		if next++; next%1000 == 0 {
			b.put([]byte("s/other"), "1")
		}
		return nil
	})
	if err != nil || next != len(decisions) {
		t.Errorf("%d rows are read with the error %v, want %d", next, err, len(decisions))
	}
}

func TestReadSamples_visitError(t *testing.T) {
	b := newBench(t, withReservoir(t, 100))
	b.decide(stream(5)...)
	b.labeled(5, 1, func(i int) time.Time { return start }, func(i int) []float64 { return []float64{1, 1} })
	enough := errors.New("enough")
	for _, last := range []int{2, 7} {
		seen := 0
		_, err := ReadSamples(t.Context(), b.store, b.pipeline(), func(*Row) error {
			if seen++; seen == last {
				return enough
			}
			return nil
		})
		if err != enough || seen != last {
			t.Errorf("after row %d the error is %v at row %d, want the one of the visit", last, err, seen)
		}
	}
}

func TestReadSamples_wrongValues(t *testing.T) {
	ms := start.UnixMilli()
	rowOf := func(rest string) string { return fmt.Sprintf(`{"v":1,"time":%d,"key":"unlucky",%s}`, ms, rest) }
	const slot2 = "v/user-orders/r/0000000002"
	snapshot := fmt.Sprintf("v/user-orders/l/marked/1/%012x/u-7", ms)
	snapshotOf := func(rest string) string {
		return fmt.Sprintf(`{"v":1,"time":%d,"key":"u-7","label":"marked","value":1,"vector":[1,2],"schema_hash":"%s"%s}`, ms, hashA, rest)
	}
	for _, tt := range []struct{ name, key, value, want string }{
		{"row: another version", slot2, `{"v":2}`, "version 2"},
		{"row: cut off", slot2, rowOf(`"vector":[1,2]`)[:40], "not JSON"},
		{"row: unknown field", slot2, rowOf(`"vector":[1,2],"more":1`), "unknown field"},
		{"row: null", slot2, rowOf(`"vector":[1,null]`), "null"},
		{"row: no vector", slot2, rowOf(`"score":0.5`), "missing"},
		{"row: score out of the range", slot2, rowOf(`"vector":[1,2],"score":1.5`), "score"},
		{"row: short vector", slot2, rowOf(`"vector":[1]`), "as many values"},
		{"row: long vector", slot2, rowOf(`"vector":[1,2,3]`), "as many values"},
		{"row: missing slot", slot2, "", "the slot is missing"},
		{"row: missing last slot", "v/user-orders/r/0000000003", "", "the slot is missing"},
		{"snapshot: unknown field", snapshot, snapshotOf(`,"more":1`), "unknown field"},
		{"snapshot: value out of the range", snapshot, strings.Replace(snapshotOf(""), `"value":1`, `"value":2`, 1), "neither 0 nor 1"},
		{"snapshot: no key", snapshot, strings.Replace(snapshotOf(""), `"key":"u-7",`, ``, 1), "missing"},
		{"snapshot: short vector", snapshot, strings.Replace(snapshotOf(""), `[1,2]`, `[1]`, 1), "as many values"},
		{"label: another version", "lc/marked/user/u-7", `{"v":3,"value":1,"time":1}`, "version 3"},
		{"label: value out of the range", "lc/marked/user/u-7", `{"v":1,"value":-1,"time":1}`, "neither 0 nor 1"},
		{"label: no time", "lc/marked/user/u-7", `{"v":1,"value":1}`, "missing"},
		{"label: missing", "lc/marked/user/u-7", "", "no label in force"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := newBench(t, withReservoir(t, 100))
			b.decide(stream(3)...)
			b.snapshot("u-7", start, 1, []float64{1, 2}, hashA)
			b.truth("u-7", 1)
			if tt.value == "" {
				b.apply(func(writes *store.Batch) error { writes.Delete([]byte(tt.key)); return nil })
			} else {
				b.put([]byte(tt.key), tt.value)
			}
			_, _, err := readAll(t.Context(), b)
			if err == nil || !strings.Contains(err.Error(), "read "+tt.key+": ") || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("the error is %v, want it to name the key and hold %q", err, tt.want)
			}
			if strings.Contains(err.Error(), "unlucky") {
				t.Errorf("the error cites the value: %v", err)
			}
			// A pass of training tells the same and gives up, and so does an export.
			if last := b.withAlgo("auto").train(); last.Status != StatusFailed || !strings.Contains(last.Reason, tt.key) {
				t.Errorf("the pass ended with %+v, want failed with the key", last)
			}
			if err := ExportCSV(t.Context(), b.store, b.pipeline(), &strings.Builder{}); err == nil || !strings.Contains(err.Error(), tt.key) {
				t.Errorf("the export ended with %v, want an error with the key", err)
			}
		})
	}
}

// withAlgo changes model.algo of the pipeline.
func (b *bench) withAlgo(algo string) *bench {
	b.t.Helper()
	p := *b.pipeline()
	p.Model.Algo = algo
	b.follow(p)
	return b
}

// A reservoir that is started anew under the reader is told as that, whatever the
// rows look like, and one that only goes on is no error.
func TestReadSamples_whileTheLoopWrites(t *testing.T) {
	same := func(*Pipeline) {}
	schema := func(p *Pipeline) { p.SchemaHash, p.Features = hashB, p.Features[:1] }
	size := func(p *Pipeline) { p.Model.Train.Reservoir = 200 }
	for _, tt := range []struct {
		name string
		// turns are the descriptions that come into force one after another, and more
		// the number of decisions after each.
		turns []func(p *Pipeline)
		more  int
		want  error
	}{
		{"it goes on", []func(*Pipeline){same}, 5000, nil},
		{"another schema", []func(*Pipeline){schema}, 1, errRestarted},
		{"another schema with as many decisions", []func(*Pipeline){schema}, 4500, errRestarted},
		{"another schema and back", []func(*Pipeline){schema, same}, 1, errRestarted},
		{"another size", []func(*Pipeline){size}, 1, errRestarted},
		{"another size with as many decisions", []func(*Pipeline){size}, 4500, errRestarted},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := newBench(t, withReservoir(t, 4000))
			// Two pages of rows: the second is read after the loop has written.
			decisions := stream(4000)
			for i := range decisions {
				decisions[i].Key += strings.Repeat("x", 400)
			}
			b.decide(decisions...)
			reader := *b.pipeline()
			rows := 0
			_, err := ReadSamples(t.Context(), b.store, &reader, func(*Row) error {
				if rows++; rows > 1 {
					return nil
				}
				for _, turn := range tt.turns {
					next := reader
					turn(&next)
					b.follow(next)
					more := stream(tt.more)
					for i := range more {
						more[i].Vector = more[i].Vector[:len(next.Features)]
					}
					b.decide(more...)
					if len(next.Features) == 1 {
						// A row of the other schema on the page that is not read yet.
						b.put(slotKey("user-orders", 3999), `{"v":1,"time":1,"key":"a","vector":[1]}`)
					}
				}
				return nil
			})
			if err != tt.want {
				t.Errorf("the error is %v, want %v", err, tt.want)
			}
			if tt.want == nil && rows != 4000 {
				t.Errorf("%d rows are read, want 4000", rows)
			}
		})
	}
}

// failing is a storage that fails from a moment on.
type failing struct {
	store.Store
	broken bool
	// under is the prefix of the only keys that cannot be got, or empty for all.
	under string
}

var errBroken = errors.New("no such device")

func (f *failing) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if f.broken && strings.HasPrefix(string(key), f.under) {
		return nil, false, errBroken
	}
	return f.Store.Get(ctx, key)
}

func (f *failing) Scan(ctx context.Context, prefix, after []byte, visit func(key, value []byte) (bool, error)) error {
	if f.broken {
		return errBroken
	}
	return f.Store.Scan(ctx, prefix, after, visit)
}

func TestReadSamples_storageFailure(t *testing.T) {
	b := newBench(t, withReservoir(t, 100))
	b.decide(stream(5)...)
	broken := &failing{Store: b.store}
	b.store = broken
	_, err := ReadSamples(t.Context(), broken, b.pipeline(), func(*Row) error { broken.broken = true; return nil })
	if !errors.Is(err, store.ErrGet) || !errors.Is(err, errBroken) {
		t.Errorf("the error is %v, want the failure of the storage", err)
	}
}
