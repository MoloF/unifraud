package model

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/store"
)

type export func(b *bench, to io.Writer) error

func (b *bench) exports() map[string]export {
	return map[string]export{
		"csv":   func(b *bench, to io.Writer) error { return ExportCSV(b.t.Context(), b.store, b.pipeline(), to) },
		"jsonl": func(b *bench, to io.Writer) error { return ExportJSONL(b.t.Context(), b.store, b.pipeline(), to) },
	}
}

func TestExport(t *testing.T) {
	b := newBench(t, withReservoir(t, 100))
	b.decide(
		Decided{Time: start, Key: "u-1", EventType: "orders.created", Vector: []float64{7, 52.5}},
		Decided{Time: start.Add(1500 * time.Millisecond), Key: `u,"2"<`, Vector: []float64{1234567, -0.000000125}},
	)
	// Made with 1 and corrected to 0; the other way round; of another schema.
	b.snapshot("u-3", start.Add(time.Hour), 1, []float64{0, 12}, hashA)
	b.truth("u-3", 0)
	b.snapshot("u-4", start.Add(-time.Hour), 0, []float64{2, 1e21}, hashA)
	b.truth("u-4", 1)
	b.snapshot("u-5", start, 0, []float64{9, 9}, hashB)
	b.truth("u-5", 0)

	want := map[string]string{
		"csv": `orders_1h,sum_30d,label,time,key,schema_hash
2,1e+21,1,2026-03-14T08:26:53.120Z,u-4,HASH
0,12,0,2026-03-14T10:26:53.120Z,u-3,HASH
7,52.5,,2026-03-14T09:26:53.120Z,u-1,HASH
1234567,-1.25e-7,,2026-03-14T09:26:54.620Z,"u,""2""<",HASH
`,
		"jsonl": `{"orders_1h":2,"sum_30d":1e+21,"label":1,"time":"2026-03-14T08:26:53.120Z","key":"u-4","schema_hash":"HASH"}
{"orders_1h":0,"sum_30d":12,"label":0,"time":"2026-03-14T10:26:53.120Z","key":"u-3","schema_hash":"HASH"}
{"orders_1h":7,"sum_30d":52.5,"label":null,"time":"2026-03-14T09:26:53.120Z","key":"u-1","schema_hash":"HASH"}
{"orders_1h":1234567,"sum_30d":-1.25e-7,"label":null,"time":"2026-03-14T09:26:54.620Z","key":"u,\"2\"<","schema_hash":"HASH"}
`,
	}
	for name, export := range b.exports() {
		var out bytes.Buffer
		if err := export(b, &out); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if want := strings.ReplaceAll(want[name], "HASH", hashA); out.String() != want {
			t.Errorf("%s is\n%s, want\n%s", name, out.String(), want)
		}
	}
}

// Without samples a table has its header and lines are not there.
func TestExport_empty(t *testing.T) {
	b := newBench(t, withReservoir(t, 100))
	for name, want := range map[string]string{"csv": "orders_1h,sum_30d,label,time,key,schema_hash\n", "jsonl": ""} {
		var out bytes.Buffer
		if err := b.exports()[name](b, &out); err != nil || out.String() != want {
			t.Errorf("%s is %q with the error %v, want %q", name, out.String(), err, want)
		}
	}
}

// Readers of the two forms get the same rows.
func TestExport_reads(t *testing.T) {
	b := newBench(t, withReservoir(t, 500))
	b.decide(stream(2000)...)
	var table, lines bytes.Buffer
	if err := b.exports()["csv"](b, &table); err != nil {
		t.Fatal(err)
	}
	if err := b.exports()["jsonl"](b, &lines); err != nil {
		t.Fatal(err)
	}
	records, err := csv.NewReader(&table).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 501 {
		t.Fatalf("the table has %d lines, want the header and 500 rows", len(records))
	}
	decoder := json.NewDecoder(&lines)
	for _, record := range records[1:] {
		var row map[string]any
		if err := decoder.Decode(&row); err != nil {
			t.Fatal(err)
		}
		sum, err := json.Marshal(row["sum_30d"])
		if err != nil {
			t.Fatal(err)
		}
		if record[1] != string(sum) || record[4] != row["key"] || record[3] != row["time"] {
			t.Fatalf("the row %v of the table is %v among the lines", record, row)
		}
	}
	if decoder.More() {
		t.Error("there are more lines than rows")
	}
}

// brokenPipe takes some bytes and fails then, as a client that has gone away does.
type brokenPipe struct{ left int }

var errGone = errors.New("the client has gone")

func (p *brokenPipe) Write(data []byte) (int, error) {
	if p.left -= len(data); p.left < 0 {
		return 0, errGone
	}
	return len(data), nil
}

// walked counts the walks through a storage.
type walked struct {
	store.Store
	walks int
}

func (w *walked) Scan(ctx context.Context, prefix, after []byte, visit func(key, value []byte) (bool, error)) error {
	w.walks++
	return w.Store.Scan(ctx, prefix, after, visit)
}

// writerFunc is a function as a writer.
type writerFunc func(data []byte) (int, error)

func (f writerFunc) Write(data []byte) (int, error) { return f(data) }

// The rows go out page by page: when the first of them are there, most of the sample is
// not read yet.
func TestExport_streams(t *testing.T) {
	b := newBench(t, withReservoir(t, 5000))
	decisions := stream(5000)
	for i := range decisions {
		decisions[i].Key = strings.Repeat("x", 1000)
	}
	b.decide(decisions...)
	for name, export := range b.exports() {
		counted := &walked{Store: b.store}
		b.store = counted
		first := 0
		if err := export(b, writerFunc(func(data []byte) (int, error) {
			if first == 0 {
				first = counted.walks
			}
			return len(data), nil
		})); err != nil {
			t.Fatal(err)
		}
		// One walk looks for snapshots.
		if first > 2 || counted.walks < 5 {
			t.Errorf("%s: the first bytes came after %d walks of %d, want one page", name, first, counted.walks)
		}
	}
}

func TestExport_goneClient(t *testing.T) {
	b := newBench(t, withReservoir(t, 5000))
	b.decide(stream(5000)...)
	for name, export := range b.exports() {
		for _, bytes := range []int{0, 100_000} {
			if err := export(b, &brokenPipe{left: bytes}); !errors.Is(err, errGone) {
				t.Errorf("%s: after %d bytes the error is %v, want the one of the client", name, bytes, err)
			}
		}
	}
}
