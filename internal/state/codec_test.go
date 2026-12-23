package state

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/feature"
)

const propertySeed = 20261222

// The test vectors stand in the decision record of the layout and come from a
// separate program, not from this codec. Their names and bytes are copied from
// there.
func TestEncode_testVector(t *testing.T) {
	t.Run("before the first event", func(t *testing.T) {
		const want = "0100ffdb8ff9ce0300ffdb8ff9ce0300000000"
		pipeline := newPipeline(t, "", "")
		value := checkRoundTrip(t, pipeline, pipeline.newState())
		if got := hex.EncodeToString(value); got != want {
			t.Errorf("bytes:\n%s\nwant:\n%s", got, want)
		}
	})
	t.Run("one event", func(t *testing.T) {
		const want = "0101a89ab59a0d00a89ab59a0d00" +
			"01b60a77fa704f8afb06019e9fd10501" +
			"01a89ab59a0d000d6f726465722e637265617465640206616d6f756e7402cdcccccccc3c60400863757272656e63790303455552" +
			"01ac8ebb89b0f6d7e0"
		pipeline := newPipeline(t, "", "      - {name: orders_1h, agg: count, window: 1h}\n")
		got := newWriter(t, newMemory(t), pipeline).apply(event.Event{
			ID:     "evt-7f3a",
			Time:   time.Date(2026, 3, 3, 9, 15, 0, 0, time.UTC),
			Type:   "order.created",
			Entity: event.Entity{Type: "user", ID: "u1"},
			Attrs:  map[string]any{"amount": 129.9, "currency": "EUR"},
			Route:  "order-created",
		})
		if hex.EncodeToString(got.Value) != want || len(got.Value) != 91 {
			t.Errorf("%d bytes:\n%x\nwant 91:\n%s", len(got.Value), got.Value, want)
		}
		decoded, err := pipeline.decode(got.Value)
		if err != nil || !reflect.DeepEqual(decoded, got.State) {
			t.Errorf("decoded: %+v, %v; want %+v", decoded, err, got.State)
		}
	})
}

// The data of every aggregation before the first event and after two events a
// minute apart, with the amounts 2 and 4 and the shop "north".
func TestEncode_dataOfFeatures(t *testing.T) {
	f64 := func(numbers ...float64) []byte {
		var out []byte
		for _, number := range numbers {
			out = append(out, h64(math.Float64bits(number))...)
		}
		return out
	}
	first, second := start, start.Add(time.Minute)
	// One bucket of 5 minutes, and its content.
	bucket := func(data ...[]byte) []byte {
		return slices.Concat(uv(1), sv(start.Unix()/300), slices.Concat(data...))
	}
	north := fnv.New64a()
	_, _ = north.Write([]byte("north"))
	set := slices.Concat(uv(1), h64(north.Sum64()), uv(2))
	intervals := slices.Concat([]byte{1}, moment(second), bucket(uv(1), f64(60, 3600)))
	zero := []byte{0}
	cases := []struct {
		feature       string
		before, after []byte
	}{
		{"agg: count, window: 1h", zero, bucket(uv(2))},
		{"agg: count, window: all", zero, slices.Concat(uv(1), sv(0), uv(2))},
		{"agg: sum, value: e.amount, window: 1h", zero, bucket(uv(2), f64(6))},
		{"agg: avg, value: e.amount, window: 1h", zero, bucket(uv(2), f64(6))},
		{"agg: min, value: e.amount, window: 1h", zero, bucket(f64(2))},
		{"agg: max, value: e.amount, window: 1h", zero, bucket(f64(4))},
		{"agg: stddev, value: e.amount, window: 1h", zero, bucket(uv(2), f64(6, 20))},
		{"agg: distinct, value: e.shop, window: 1h", zero, bucket(set)},
		{"agg: entropy, value: e.shop, window: 1h", zero, bucket(set)},
		{"agg: interval_mean, window: 1h", []byte{0, 0}, intervals},
		{"agg: interval_cv, window: 1h", []byte{0, 0}, intervals},
		{"agg: last, value: e.amount", zero, slices.Concat([]byte{1}, moment(second), f64(4))},
		{"agg: since_last", zero, slices.Concat([]byte{1}, moment(second))},
		{"agg: age", zero, slices.Concat([]byte{1}, moment(first))},
		// These two have no state and are not in the value.
		{"agg: value, value: e.amount", nil, nil},
		{"expr: 1 + 1", nil, nil},
	}
	for _, tc := range cases {
		t.Run(tc.feature, func(t *testing.T) {
			pipeline := newPipeline(t, "    history: 0\n    dedup: 0\n", "      - {name: tested, "+tc.feature+"}\n")
			whole := func(count uint64, first, last time.Time, data []byte) []byte {
				features := uv(0)
				if data != nil {
					definition := pipeline.features.Schema().Features[0].Hash
					features = slices.Concat(uv(1), definition[:], uv(uint64(len(data))), data)
				}
				return slices.Concat([]byte{1}, uv(count), moment(first), moment(last), features, uv(0, 0))
			}
			state, run := pipeline.newState(), pipeline.features.NewRun()
			if got, want := pipeline.encode(state, 0), whole(0, time.Time{}, time.Time{}, tc.before); !bytes.Equal(got, want) {
				t.Errorf("before the events:\n%x\nwant:\n%x", got, want)
			}
			for i, amount := range []int64{2, 4} {
				ev := order(i, time.Duration(i)*time.Minute, map[string]any{"amount": amount, "shop": "north"})
				pipeline.apply(run, state, &ev)
			}
			if got, want := pipeline.encode(state, 0), whole(2, first, second, tc.after); !bytes.Equal(got, want) {
				t.Errorf("after two events:\n%x\nwant:\n%x", got, want)
			}
		})
	}
}

// An entry of the history with every type of attribute.
func TestEncode_history(t *testing.T) {
	pipeline := newPipeline(t, "    history: 1\n    dedup: 0\n", "")
	state := pipeline.newState()
	ev := order(1, 0, map[string]any{"d": "x", "c": true, "b": 0.5, "a": int64(-3), "e": false})
	pipeline.apply(pipeline.features.NewRun(), state, &ev)
	want := slices.Concat([]byte{1}, uv(1), moment(start), moment(start), uv(0),
		uv(1), moment(start), str("orders.created"), uv(5),
		str("a"), []byte{1}, sv(-3), str("b"), []byte{2}, h64(math.Float64bits(0.5)),
		str("c"), []byte{4, 1}, str("d"), []byte{3}, str("x"), str("e"), []byte{4, 0}, uv(0))
	if got := pipeline.encode(state, 0); !bytes.Equal(got, want) {
		t.Errorf("bytes:\n%x\nwant:\n%x", got, want)
	}
}

func TestEventHash(t *testing.T) {
	cases := []struct {
		route, id string
		want      uint64
	}{
		{"a", "bc", 0xca907677e91e9e04},
		{"ab", "c", 0x6fb5de8fa8b485eb},
	}
	for _, tc := range cases {
		if got := eventHash(tc.route, tc.id); got != tc.want {
			t.Errorf("eventHash(%q, %q) = %016x, want %016x", tc.route, tc.id, got, tc.want)
		}
	}
}

func randomTime(random *rand.Rand) time.Time {
	// Around the epoch and far from it, on both sides.
	seconds := random.Int64N(200_000_000_000) - 100_000_000_000
	if random.IntN(3) == 0 {
		seconds = random.Int64N(10) - 5
	}
	return time.Unix(seconds, random.Int64N(nanosecondsInSecond)).UTC()
}

func randomFloat(random *rand.Rand) float64 {
	special := []float64{0, math.Copysign(0, -1), math.Inf(1), math.Inf(-1), math.MaxFloat64, math.SmallestNonzeroFloat64}
	if n := random.IntN(20); n < len(special) {
		return special[n]
	}
	return random.NormFloat64() * 1e6
}

func randomText(random *rand.Rand, longest int) string {
	letters := []rune("ab/%\x00é漢🙂")
	var text strings.Builder
	for range random.IntN(longest + 1) {
		text.WriteRune(letters[random.IntN(len(letters))])
	}
	return text.String()
}

// randomState makes a state a pipeline could hold: lists are in their order
// and nil when empty.
func randomState(random *rand.Rand, pipeline *Pipeline) *State {
	state := pipeline.newState()
	state.Count = random.Uint64N(1 << random.IntN(63))
	state.FirstSeen, state.LastSeen = randomTime(random), randomTime(random)
	for i, info := range pipeline.features.States() {
		if random.IntN(4) == 0 {
			continue
		}
		state.Features[i] = randomFeature(random, info, state.LastSeen, random.IntN(101), 10)
	}
	for range random.IntN(pipeline.history + 1) {
		state.History = append(state.History, randomEntry(random, random.IntN(maxAttrs+1), 10))
	}
	for range random.IntN(pipeline.dedup + 1) {
		state.Dedup = append(state.Dedup, random.Uint64())
	}
	return state
}

func randomEntry(random *rand.Rand, attrs, longest int) Entry {
	entry := Entry{Time: randomTime(random), Type: randomText(random, longest)}
	for i := range attrs {
		values := []any{int64(random.Uint64()), randomFloat(random), randomText(random, longest), random.IntN(2) == 0}
		entry.Attrs = append(entry.Attrs, Attr{Name: fmt.Sprintf("a%02d", i), Value: values[random.IntN(len(values))]})
	}
	return entry
}

// randomFeature fills percent of the buckets of the window at the last moment
// of the key.
func randomFeature(random *rand.Rand, info feature.StateInfo, lastSeen time.Time, percent, values int) feature.State {
	fields := info.Fields
	var state feature.State
	if fields.Time && random.IntN(4) > 0 {
		state.Seen, state.Time = true, randomTime(random)
		if fields.Number {
			state.Number = randomFloat(random)
		}
	}
	if !fields.Buckets {
		return state
	}
	oldest, newest := info.Bounds(lastSeen)
	for index := oldest; index <= newest; index++ {
		if random.IntN(100) >= percent {
			continue
		}
		bucket := feature.Bucket{Index: index}
		if fields.Count {
			bucket.Count = 1 + random.Uint64N(1<<40)
		}
		if fields.Total {
			bucket.Total = randomFloat(random)
		}
		if fields.Squares {
			bucket.Squares = randomFloat(random)
		}
		if fields.Values {
			for range 1 + random.IntN(values) {
				bucket.Values = append(bucket.Values, feature.ValueCount{Hash: random.Uint64(), Count: 1 + random.Uint64N(1000)})
			}
			slices.SortFunc(bucket.Values, func(a, b feature.ValueCount) int {
				if a.Hash < b.Hash {
					return -1
				}
				return 1
			})
		}
		state.Buckets = append(state.Buckets, bucket)
	}
	return state
}

func checkRoundTrip(t *testing.T, pipeline *Pipeline, state *State) []byte {
	t.Helper()
	value := pipeline.encode(state, 0)
	decoded, err := pipeline.decode(value)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !reflect.DeepEqual(decoded, state) {
		t.Fatalf("decoded state differs:\n%+v\nwant:\n%+v", decoded, state)
	}
	if again := pipeline.encode(decoded, len(value)); !bytes.Equal(again, value) {
		t.Fatalf("the second encoding differs:\n%x\nwant:\n%x", again, value)
	}
	return value
}

func TestCodec_roundTrip(t *testing.T) {
	t.Logf("seed %d", propertySeed)
	random := rand.New(rand.NewPCG(propertySeed, 1))
	pipeline := newPipeline(t, "", everyFeature)
	for range 300 {
		checkRoundTrip(t, pipeline, randomState(random, pipeline))
	}
}

func TestCodec_emptyState(t *testing.T) {
	for _, features := range []string{"", everyFeature} {
		pipeline := newPipeline(t, "", features)
		checkRoundTrip(t, pipeline, pipeline.newState())
	}
}

// The largest state the config allows: 256 features of 240 buckets, a full
// history of full events and a full ring of hashes. The sets hold a few
// values: full ones would take tens of megabytes.
func TestCodec_largestState(t *testing.T) {
	t.Logf("seed %d", propertySeed)
	random := rand.New(rand.NewPCG(propertySeed, 2))
	aggregations := []string{"agg: count", "agg: stddev, value: e.amount", "agg: distinct, value: e.shop", "agg: interval_cv"}
	var features strings.Builder
	for i := range 256 {
		fmt.Fprintf(&features, "      - {name: f%d, %s, window: 24h, buckets: 240}\n", i, aggregations[i%len(aggregations)])
	}
	pipeline := newPipeline(t, "    history: 500\n    dedup: 1024\n", features.String())
	state := pipeline.newState()
	state.Count, state.FirstSeen, state.LastSeen = math.MaxUint64, randomTime(random), randomTime(random)
	for i, info := range pipeline.features.States() {
		state.Features[i] = randomFeature(random, info, state.LastSeen, 100, 3)
	}
	// One set is full.
	full := &state.Features[2].Buckets[0]
	full.Values = nil
	for i := range uint64(feature.MaxValues) {
		full.Values = append(full.Values, feature.ValueCount{Hash: i, Count: 1})
	}
	for range 500 {
		state.History = append(state.History, randomEntry(random, maxAttrs, 16))
	}
	for range 1024 {
		state.Dedup = append(state.Dedup, random.Uint64())
	}
	value := checkRoundTrip(t, pipeline, state)
	t.Logf("the value has %d bytes", len(value))
}

// smallState is a state with something in every part and few bytes.
func smallState(t *testing.T, pipeline *Pipeline) *State {
	t.Helper()
	run := pipeline.features.NewRun()
	state := pipeline.newState()
	for i := range 3 {
		ev := order(i, time.Duration(i)*time.Minute, map[string]any{"amount": float64(i), "shop": "north", "gift": true, "items": int64(i)})
		ev.Type = "orders.paid"
		if _, applied := pipeline.apply(run, state, &ev); !applied {
			t.Fatal("the event was not applied")
		}
	}
	return state
}

func TestDecode_brokenValue(t *testing.T) {
	pipeline := newPipeline(t, "", everyFeature)
	value := pipeline.encode(smallState(t, pipeline), 0)
	if _, err := pipeline.decode(value); err != nil {
		t.Fatalf("the whole value: %v", err)
	}
	for size := range value {
		if state, err := pipeline.decode(value[:size]); err == nil || state != nil {
			t.Errorf("cut to %d bytes of %d: state = %v, err = %v; want an error alone", size, len(value), state, err)
		}
	}
	for _, extra := range []byte{0, 1, 255} {
		if state, err := pipeline.decode(append(slices.Clone(value), extra)); err == nil || state != nil {
			t.Errorf("with an extra byte %d: state = %v, err = %v; want an error alone", extra, state, err)
		}
	}
	for _, other := range []byte{0, 2, 255} {
		changed := slices.Clone(value)
		changed[0] = other
		if state, err := pipeline.decode(changed); err == nil || state != nil || !strings.Contains(err.Error(), fmt.Sprintf("version %d", other)) {
			t.Errorf("version %d: state = %v, err = %v; want an error that names it", other, state, err)
		}
	}
}

// A spoiled value may still be a value, but it never makes the decoder or
// the features panic, and a length in it never takes memory the input does
// not back.
func TestDecode_spoiledBytes(t *testing.T) {
	t.Logf("seed %d", propertySeed)
	random := rand.New(rand.NewPCG(propertySeed, 3))
	pipeline := newPipeline(t, "", everyFeature)
	value := pipeline.encode(smallState(t, pipeline), 0)
	run := pipeline.features.NewRun()
	refused := 0
	for range 5000 {
		changed := slices.Clone(value)
		for range 1 + random.IntN(3) {
			changed[1+random.IntN(len(changed)-1)] = byte(random.Uint32())
		}
		state, err := pipeline.decode(changed)
		if err != nil {
			refused++
			continue
		}
		run.Read(state.Features, state.LastSeen)
	}
	if refused == 0 {
		t.Error("no spoiled value was refused")
	}
}

// The functions below write the primitives of a value by hand.

func uv(numbers ...uint64) []byte {
	var out []byte
	for _, number := range numbers {
		out = binary.AppendUvarint(out, number)
	}
	return out
}

func sv(number int64) []byte { return binary.AppendVarint(nil, number) }

func h64(hash uint64) []byte { return binary.LittleEndian.AppendUint64(nil, hash) }

func str(text string) []byte { return slices.Concat(uv(uint64(len(text))), []byte(text)) }

func moment(at time.Time) []byte { return slices.Concat(sv(at.Unix()), uv(uint64(at.Nanosecond()))) }

// Every refusal of the decoder. A case replaces one part of a sound value.
func TestDecode_refusals(t *testing.T) {
	pipeline := newPipeline(t, "    history: 0\n    dedup: 0\n", `      - {name: orders, agg: count, window: 10m, buckets: 2}
      - {name: shops, agg: distinct, value: e.shop, window: 10m, buckets: 2}
      - {name: rhythm, agg: interval_mean, window: 10m, buckets: 2}
      - {name: last_amount, agg: last, value: e.amount}
      - {name: orders_all, agg: count, window: all}
`)
	const orders, shops, rhythm, last, all = 0, 1, 2, 3, 4
	// The window of two buckets of 5 minutes covers now-1 and now.
	now := start.Unix() / 300

	of := func(place int, data ...[]byte) []byte {
		definition := pipeline.features.States()[place].Definition
		body := slices.Concat(data...)
		return slices.Concat(definition[:], uv(uint64(len(body))), body)
	}
	other := func(number uint64, data []byte) []byte {
		return slices.Concat(h64(number), uv(uint64(len(data))), data)
	}
	one := func(item []byte) []byte { return slices.Concat(uv(1), item) }
	entry := func(attrs uint64, data ...[]byte) []byte {
		return one(slices.Concat(moment(start), str("orders.created"), uv(attrs), slices.Concat(data...)))
	}
	attr := func(name string, value ...byte) []byte { return slices.Concat(str(name), value) }
	set := func(count int) []byte {
		out := uv(uint64(count))
		for i := range count {
			out = slices.Concat(out, h64(uint64(i)), uv(1))
		}
		return out
	}
	features := func(count int) []byte {
		out := uv(uint64(count))
		for i := range count {
			out = append(out, other(uint64(i), nil)...)
		}
		return out
	}
	entries := func(count int) []byte {
		return append(uv(uint64(count)), bytes.Repeat(slices.Concat(moment(start), str(""), uv(0)), count)...)
	}
	attrs := func(count int) []byte {
		var out []byte
		for i := range count {
			out = append(out, attr(fmt.Sprintf("a%02d", i), tagBool, 1)...)
		}
		return entry(uint64(count), out)
	}
	hashes := func(count int) []byte { return append(uv(uint64(count)), make([]byte, 8*count)...) }
	// A number of 65 bits.
	long := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02}

	// parts are the parts of a value in their order; nil is a sound one.
	type parts struct{ version, count, first, last, features, history, dedup, extra []byte }
	cases := []struct {
		name  string
		parts parts
		// reason is empty for a value on the border, which is sound.
		reason string
	}{
		{"sound", parts{}, ""},

		{"version", parts{version: []byte{2}}, "unknown version 2"},
		{"byte after dedup", parts{extra: []byte{0}}, "extra bytes"},
		{"uv over 64 bits", parts{count: long}, "64 bits"},
		{"sv over 64 bits", parts{first: long}, "64 bits"},
		{"nanoseconds of a second", parts{last: slices.Concat(sv(0), uv(1_000_000_000))}, "nanoseconds"},
		{"most nanoseconds", parts{first: slices.Concat(sv(0), uv(999_999_999))}, ""},
		{"opt", parts{features: one(of(last, []byte{2}))}, "a flag is 2"},
		{"boolean", parts{history: entry(1, attr("a", tagBool, 2))}, "a flag is 2"},
		{"type 0 of an attribute", parts{history: entry(1, attr("a", 0, 0))}, "unknown type 0"},
		{"type 5 of an attribute", parts{history: entry(1, attr("a", 5, 0))}, "unknown type 5"},

		{"data longer than the feature", parts{features: one(of(last, []byte{0, 0}))}, "extra bytes"},
		{"data shorter than the feature", parts{features: one(of(orders, uv(1), sv(now)))}, "cut short"},
		{"no data", parts{features: one(of(orders))}, "cut short"},
		{"length over the input", parts{features: one(slices.Concat(h64(1), uv(1_000_000)))}, "cut short"},
		{"feature twice", parts{features: slices.Concat(uv(2), of(last, []byte{0}), of(last, []byte{0}))}, "twice"},
		{"unknown feature twice", parts{features: slices.Concat(uv(2), other(7, nil), other(7, nil))}, "twice"},
		{"unknown feature is not read", parts{features: one(other(7, []byte{9, 9, 9}))}, ""},

		{"256 features", parts{features: features(256)}, ""},
		{"257 features", parts{features: features(257)}, "limit is 256"},
		{"3 buckets of 2", parts{features: one(of(orders, uv(3), sv(now-2), uv(1), sv(now-1), uv(1), sv(now), uv(1)))}, "limit is 2"},
		{"2 buckets of all time", parts{features: one(of(all, uv(2), sv(0), uv(1), sv(1), uv(1)))}, "limit is 1"},
		{"128 values", parts{features: one(of(shops, uv(1), sv(now), set(128)))}, ""},
		{"129 values", parts{features: one(of(shops, uv(1), sv(now), set(129)))}, "limit is 128"},
		{"500 events", parts{history: entries(500)}, ""},
		{"501 events", parts{history: entries(501)}, "limit is 500"},
		{"16 attributes", parts{history: attrs(16)}, ""},
		{"17 attributes", parts{history: attrs(17)}, "limit is 16"},
		{"1024 hashes", parts{dedup: hashes(1024)}, ""},
		{"1025 hashes", parts{dedup: hashes(1025)}, "limit is 1024"},
		{"string of 64 bytes", parts{history: entry(1, attr("a", tagString), str(strings.Repeat("x", 64)))}, ""},
		{"string of 65 bytes", parts{history: entry(1, attr("a", tagString), str(strings.Repeat("x", 65)))}, "limit is 64"},
		{"count over the input", parts{dedup: uv(2)}, "cut short"},

		{"both buckets", parts{features: one(of(orders, uv(2), sv(now-1), uv(1), sv(now), uv(1)))}, ""},
		{"buckets out of order", parts{features: one(of(orders, uv(2), sv(now), uv(1), sv(now-1), uv(1)))}, "buckets are out of order"},
		{"bucket twice", parts{features: one(of(orders, uv(2), sv(now), uv(1), sv(now), uv(1)))}, "buckets are out of order"},
		{"values out of order", parts{features: one(of(shops, uv(1), sv(now), uv(2), h64(2), uv(1), h64(1), uv(1)))}, "values of a set are out of order"},
		{"value twice", parts{features: one(of(shops, uv(1), sv(now), uv(2), h64(2), uv(1), h64(2), uv(1)))}, "values of a set are out of order"},
		// As bytes of the value the second hash is the lesser one.
		{"values in order as numbers", parts{features: one(of(shops, uv(1), sv(now), uv(2), h64(0xff), uv(1), h64(0x100), uv(1)))}, ""},
		{"attributes out of order", parts{history: entry(2, attr("b", tagBool, 1), attr("a", tagBool, 1))}, "attributes of an event are out of order"},
		{"attribute twice", parts{history: entry(2, attr("a", tagBool, 1), attr("a", tagBool, 1))}, "attributes of an event are out of order"},
		{"bucket before the window", parts{features: one(of(orders, uv(1), sv(now-2), uv(1)))}, "out of the window"},
		{"bucket after the window", parts{features: one(of(orders, uv(1), sv(now+1), uv(1)))}, "out of the window"},
		{"bucket of all time with an index", parts{features: one(of(all, uv(1), sv(1), uv(1)))}, "out of the window"},
		{"n of 0", parts{features: one(of(orders, uv(1), sv(now), uv(0)))}, "holds nothing"},
		{"n of 0 intervals", parts{features: one(of(rhythm, []byte{0}, uv(1), sv(now), uv(0), make([]byte, 16)))}, "holds nothing"},
		{"count of a value of 0", parts{features: one(of(shops, uv(1), sv(now), uv(1), h64(1), uv(0)))}, "holds nothing"},
		{"set of 0 values", parts{features: one(of(shops, uv(1), sv(now), uv(0)))}, "holds nothing"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			part := func(given, sound []byte) []byte {
				if given != nil {
					return given
				}
				return sound
			}
			value := slices.Concat(part(tc.parts.version, []byte{1}), part(tc.parts.count, uv(1)),
				part(tc.parts.first, moment(start)), part(tc.parts.last, moment(start)),
				part(tc.parts.features, uv(0)), part(tc.parts.history, uv(0)), part(tc.parts.dedup, uv(0)), tc.parts.extra)
			state, err := pipeline.decode(value)
			if tc.reason == "" {
				if err != nil {
					t.Errorf("err = %v, want none", err)
				}
				return
			}
			if state != nil || err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Errorf("state = %+v, err = %v; want an error alone with %q", state, err, tc.reason)
			}
		})
	}
}

// The features the value does not hold start empty.
func TestDecode_featureWithoutState(t *testing.T) {
	bare := newPipeline(t, "", "")
	pipeline := newPipeline(t, "", everyFeature)
	state, err := pipeline.decode(bare.encode(bare.newState(), 0))
	if err != nil || !reflect.DeepEqual(state, pipeline.newState()) {
		t.Errorf("state = %+v, err = %v; want the empty one", state, err)
	}
}
