package model

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/store"
)

// The vector of the format: a hash with the highest bit set is in it, so a number read
// as signed gives another slot.
func TestReservoirSlotOf(t *testing.T) {
	d := &Decided{Key: "acme/42", Time: time.UnixMilli(1773480413120)}
	for _, tt := range []struct {
		seen, slot int64
		taken      bool
	}{
		{1, 1, true},
		{50000, 50000, true},
		{70000, 8974, true},
		{70003, 62172, false},
	} {
		slot, taken := new(reservoir).slotOf("payments", d, tt.seen, 50000)
		if slot != tt.slot || taken != tt.taken {
			t.Errorf("decision %d: slot %d, taken %v; want %d, %v", tt.seen, slot, taken, tt.slot, tt.taken)
		}
	}
	if key := string(slotKey("payments", 8974)); key != "v/payments/r/0000008974" {
		t.Errorf("the key is %s", key)
	}
}

// withReservoir is the usual pipeline without a model and with another reservoir.
func withReservoir(t testing.TB, size int) Pipeline {
	p := usual(t)
	p.Model.Algo = "none"
	p.Model.Train.Reservoir = size
	return p
}

func TestModelsAdd_formats(t *testing.T) {
	b := newBench(t, withReservoir(t, 10))
	at := time.UnixMilli(1773480413120)
	b.decide(
		Decided{Time: at, Key: "acme/42", EventType: "orders.<created>", Vector: []float64{3, 48.5}},
		Decided{Time: time.UnixMilli(-5), Key: "b%\"\n", Vector: []float64{-1e-9, 1e21}},
	)
	checkDump(t, dump(t, b.store, nil), map[string]string{
		"v/user-orders/r/0000000001": `{"v":1,"time":1773480413120,"key":"acme/42","event_type":"orders.<created>","vector":[3,48.5]}`,
		"v/user-orders/r/0000000002": `{"v":1,"time":-5,"key":"b%\"\n","vector":[-1e-9,1e+21]}`,
		"vn/user-orders":             `{"v":1,"schema_hash":"` + hashA + `","reservoir":10,"seen":2,"labeled":{}}`,
	})

	// The rows read back as they were.
	var keys []string
	if _, err := ReadSamples(t.Context(), b.store, b.pipeline(), func(row *Row) error {
		keys = append(keys, fmt.Sprintf("%s %d %v", row.Key, row.Time.UnixMilli(), row.Vector))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"acme/42 1773480413120 [3 48.5]", "b%\"\n -5 [-1e-09 1e+21]"}; !slices.Equal(keys, want) {
		t.Errorf("the rows are %q, want %q", keys, want)
	}
}

func TestModelsAdd_withoutFeatures(t *testing.T) {
	p := withReservoir(t, 10)
	p.Features = nil
	b := newBench(t, p)
	b.decide(Decided{Time: start, Key: "a"})
	want := fmt.Sprintf(`{"v":1,"time":%d,"key":"a","vector":[]}`, start.UnixMilli())
	if got := dump(t, b.store, []byte("v/"))["v/user-orders/r/0000000001"]; got != want {
		t.Errorf("the row is %s, want %s", got, want)
	}
	rows := 0
	if _, err := ReadSamples(t.Context(), b.store, b.pipeline(), func(*Row) error { rows++; return nil }); err != nil || rows != 1 {
		t.Errorf("%d rows are read with the error %v, want 1", rows, err)
	}
}

// The same input gives the same rows, wherever the batches end and however often the
// process starts anew.
func TestModelsAdd_repeats(t *testing.T) {
	decisions := stream(3000)
	run := func(batch, restart int) map[string]string {
		b := newBench(t, withReservoir(t, 100))
		for from := 0; from < len(decisions); from += batch {
			b.decide(decisions[from:min(from+batch, len(decisions))]...)
			if from/batch%restart == restart-1 {
				b.open(*b.pipeline())
			}
		}
		return dump(t, b.store, nil)
	}
	want := run(3000, 1000)
	if len(want) != 101 {
		t.Fatalf("the storage has %d keys, want 100 rows and the counters", len(want))
	}
	for _, batches := range [][2]int{{3000, 1000}, {7, 3}, {1, 100}} {
		checkDump(t, run(batches[0], batches[1]), want)
	}
	taken := 0
	for key := range want {
		if !strings.HasPrefix(key, "vn/") && want[key] != "" {
			taken++
		}
	}
	if taken != 100 {
		t.Errorf("%d slots are taken, want 100", taken)
	}
}

// Every decision must have the same chance to stay, the first one and the last.
func TestModelsAdd_even(t *testing.T) {
	const pipelines, size, seen = 400, 50, 1000
	parts := make([]float64, 10)
	decisions := stream(seen)
	for i := range pipelines {
		r := &reservoir{counts: sampleCounts{size: size}}
		slots := make(map[int64]int)
		for number := range decisions {
			if slot, taken := r.slotOf(fmt.Sprintf("p-%d", i), &decisions[number], int64(number+1), size); taken {
				slots[slot] = number
			}
		}
		for number := range maps.Values(slots) {
			parts[number*len(parts)/seen]++
		}
	}
	// 2000 are expected in every part, with a deviation of 42.
	const want = float64(pipelines) * size / 10
	for i, got := range parts {
		if math.Abs(got-want) > 5*math.Sqrt(want) {
			t.Errorf("part %d of the decisions has %v rows, want about %v", i, got, want)
		}
	}
}

func TestModelsAdd_startsAnew(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(p *Pipeline)
	}{
		{"another schema", func(p *Pipeline) { p.SchemaHash = hashB }},
		{"another size", func(p *Pipeline) { p.Model.Train.Reservoir = 50 }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			old := withReservoir(t, 100)
			b := newBench(t, old)
			b.decide(stream(60)...)
			b.put(countsKey("user-orders"), strings.Replace(dump(t, b.store, nil)["vn/user-orders"], "{}", `{"marked":{"0":4,"1":2}}`, 1))
			b.open(old)
			before := dump(t, b.store, nil)

			next := old
			tt.change(&next)
			b.follow(next)
			// Until the first decision nothing is written, and the old one can come back.
			checkDump(t, dump(t, b.store, nil), before)
			checkRows(t, b, 0)
			b.follow(old)
			checkRows(t, b, 60)
			b.follow(next)

			b.decide(stream(2)...)
			checkRows(t, b, 2)
			counts, err := readCounts(t.Context(), b.store, "user-orders")
			if err != nil {
				t.Fatal(err)
			}
			if counts.seen != 2 || counts.schemaHash != next.SchemaHash || counts.size != int64(next.Model.Train.Reservoir) {
				t.Errorf("the counters are %+v, want 2 decisions of the new reservoir", counts)
			}
			if counts.labeled["marked"] != [2]int64{4, 2} {
				t.Errorf("the numbers of the snapshots are %v, want them as they were", counts.labeled)
			}
			// The old rows are over: now it is their reservoir that starts anew.
			b.follow(old)
			checkRows(t, b, 0)
		})
	}
}

func checkRows(t *testing.T, b *bench, want int) {
	t.Helper()
	rows := 0
	if _, err := ReadSamples(t.Context(), b.store, b.pipeline(), func(*Row) error { rows++; return nil }); err != nil {
		t.Fatalf("read the samples: %v", err)
	}
	if rows != want {
		t.Errorf("%d rows are read, want %d", rows, want)
	}
}

func TestModelsAdd_noReservoir(t *testing.T) {
	b := newBench(t, withReservoir(t, 0))
	b.decide(stream(10)...)
	checkDump(t, dump(t, b.store, nil), nil)
	checkRows(t, b, 0)
}

func TestReadCounts_wrongValues(t *testing.T) {
	const good = `{"v":1,"schema_hash":"unlucky","reservoir":50000,"seen":184220,"labeled":{"unlucky":{"0":1840,"1":96}}}`
	counts, err := decodeCounts([]byte(good))
	if err != nil {
		t.Fatal(err)
	}
	if encoded, err := counts.encode(); err != nil || string(encoded) != good {
		t.Fatalf("the value came back as %s with the error %v, want %s", encoded, err, good)
	}
	for _, tt := range []struct{ name, old, new, want string }{
		{"another version of the value", `"v":1`, `"v":2`, "version 2"},
		{"cut off", `96}}}`, ``, "not JSON"},
		{"unknown field", `"seen"`, `"count":1,"seen"`, "unknown field"},
		{"null", `184220`, `null`, "null"},
		{"a share", `184220`, `184220.5`, "wrong type"},
		{"no field", `"seen":184220,`, ``, "missing"},
		{"no hash", `"schema_hash":"unlucky"`, `"schema_hash":""`, "hash"},
		{"below zero", `184220`, `-184220`, "below zero"},
		{"one value of a label", `"0":1840,`, ``, "missing"},
		{"a third value of a label", `"0":1840`, `"2":1840`, "unknown field"},
		{"snapshots below zero", `1840`, `-1840`, "below zero"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := usual(t)
			b := newBench(t, p)
			b.put(store.Key("vn", "user-orders"), strings.Replace(good, tt.old, tt.new, 1))
			_, err := Open(t.Context(), b.options(), p)
			if err == nil || !strings.Contains(err.Error(), "read vn/user-orders: ") || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("the error is %v, want it to name the key and hold %q", err, tt.want)
			}
			if strings.Contains(err.Error(), "unlucky") || strings.Contains(err.Error(), "184") {
				t.Errorf("the error cites the value: %v", err)
			}
		})
	}
}
