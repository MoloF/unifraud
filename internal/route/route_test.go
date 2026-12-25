package route

import (
	"bytes"
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
)

// exampleRoutes are the routes the spec shows as its example, word for word.
const exampleRoutes = `
  # One record, one event. The route is picked by the topic and body.type.
  - name: order-created
    topics: [shop.orders]
    when: body.type == "order_created"
    event:
      id: =headers["x-event-id"]
      time: =body.timestamp ?? body.payload?.createdAt
      type: order.created
      entity:
        type: user
        id: =coalesce(body.payload.userId, body.payload.accountId)
      attrs:
        amount: =num(body.payload.amount)
        currency: =body.payload.currency ?? "EUR"
        lines: =len(body.payload.items ?? [])
        channel: web
      links:
        device: =body.payload.deviceId
        ip: =hash(body.payload.ip)

  # One record, several events: an event per order line.
  - name: order-lines
    topics: [shop.orders]
    when: body.type == "order_created"
    foreach: body.payload.items
    event:
      time: =body.timestamp
      type: order.line
      entity: {type: user, id: =body.payload.userId}
      attrs: {sku: =item.sku, qty: =num(item.qty)}

  # A label from an array of tags: an empty array takes the label off.
  - name: account-tags
    source: main
    topics: ["accounts.*"]
    when: body.type == "tags_changed"
    label:
      name: fraud
      entity: {type: user, id: =body.payload.userId}
      value: '=len(body.payload.tags) > 0 ? 1 : 0'
      reason: '=join(body.payload.tags, ",")'
      time: =body.timestamp
`

func TestMap_canonExample(t *testing.T) {
	set := newSet(t, maxResults, exampleRoutes)
	user := event.Entity{Type: "user", ID: "1042"}
	ordered := time.Date(2026, 3, 3, 9, 15, 0, 0, time.UTC)
	tagged := time.Date(2026, 3, 5, 14, 2, 0, 0, time.UTC)
	tests := []struct {
		name   string
		record event.Record
		want   []Item
	}{
		{
			name: "one record, three events",
			record: event.Record{
				Source: "main", Topic: "shop.orders", Partition: 3, Offset: 1207,
				Headers: map[string]string{"x-event-id": "evt-7f3a"},
				Time:    recordTime,
				Value: []byte(`{
  "type": "order_created",
  "timestamp": "2026-03-03T09:15:00Z",
  "payload": {
    "userId": 1042,
    "amount": "129.90",
    "ip": "203.0.113.7",
    "deviceId": "d-55c1",
    "items": [{"sku": "a1", "qty": 2}, {"sku": "b9", "qty": 1}]
  }
}`),
			},
			want: []Item{
				{Event: &event.Event{
					ID: "evt-7f3a", Time: ordered, Type: "order.created", Entity: user, Route: "order-created",
					Attrs: map[string]any{"amount": 129.9, "currency": "EUR", "lines": 2, "channel": "web"},
					Links: map[string]string{"device": "d-55c1", "ip": "fec52565aa0cf18f"},
				}},
				{Event: &event.Event{
					ID: "shop.orders/3/1207#0", Time: ordered, Type: "order.line", Entity: user, Route: "order-lines",
					Attrs: map[string]any{"sku": "a1", "qty": int64(2)}, Links: map[string]string{},
				}},
				{Event: &event.Event{
					ID: "shop.orders/3/1207#1", Time: ordered, Type: "order.line", Entity: user, Route: "order-lines",
					Attrs: map[string]any{"sku": "b9", "qty": int64(1)}, Links: map[string]string{},
				}},
			},
		},
		{
			name: "tags set the label",
			record: event.Record{
				Source: "main", Topic: "accounts.tags", Offset: 5, Time: recordTime,
				Value: []byte(`{"type": "tags_changed", "timestamp": "2026-03-05T14:02:00Z", "payload": {"userId": 1042, "tags": ["chargeback", "manual_ban"]}}`),
			},
			want: []Item{{Label: &event.Label{
				Name: "fraud", Entity: user, Value: 1, Reason: "chargeback,manual_ban", Source: "route", By: "account-tags", Time: tagged,
			}}},
		},
		{
			name: "no tags take the label off",
			record: event.Record{
				Source: "main", Topic: "accounts.tags", Offset: 6, Time: recordTime,
				Value: []byte(`{"type": "tags_changed", "timestamp": "2026-03-05T14:02:00Z", "payload": {"userId": 1042, "tags": []}}`),
			},
			want: []Item{{Label: &event.Label{
				Name: "fraud", Entity: user, Value: 0, Reason: "", Source: "route", By: "account-tags", Time: tagged,
			}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := set.Map(tt.record)
			if got.Outcome != Processed || got.Err != nil {
				t.Fatalf("outcome %d, error %v", got.Outcome, got.Err)
			}
			if len(got.Items) != len(tt.want) {
				t.Fatalf("got %d items, want %d", len(got.Items), len(tt.want))
			}
			for i := range tt.want {
				if !reflect.DeepEqual(got.Items[i], tt.want[i]) {
					t.Errorf("item %d:\ngot  %+v %+v\nwant %+v %+v", i, got.Items[i].Event, got.Items[i].Label, tt.want[i].Event, tt.want[i].Label)
				}
			}
		})
	}
}

func TestMap_defaults(t *testing.T) {
	set := newSet(t, maxResults, `
  - name: plain
    topics: [t]
    event: {type: seen, entity: {type: user, id: =body.id}}
    label: {name: known, entity: {type: user, id: =body.id}, value: 1}
  - name: empty
    topics: [t]
    event: {id: =body.none, time: '=""', type: seen, entity: {type: user, id: =body.id}}
    label: {name: known, entity: {type: user, id: =body.id}, value: 1, time: =body.none, reason: =body.none}
`)
	got := set.Map(recordOf(`{"id": "u1"}`))
	if got.Outcome != Processed || len(got.Items) != 4 {
		t.Fatalf("outcome %d, %d items, error %v", got.Outcome, len(got.Items), got.Err)
	}
	want := time.Date(2026, 3, 3, 9, 15, 1, 250_000_000, time.UTC)
	for i, item := range got.Items {
		if item.Event != nil {
			if item.Event.ID != "t/3/1207" || item.Event.Time != want {
				t.Errorf("item %d: ID %q at %v, want t/3/1207 at %v", i, item.Event.ID, item.Event.Time, want)
			}
			continue
		}
		if item.Label.Time != want || item.Label.Reason != "" {
			t.Errorf("item %d: label at %v with reason %q, want %v and no reason", i, item.Label.Time, item.Label.Reason, want)
		}
	}
}

// TestMap_recordTime has records with times no message can carry: such a time is
// no time for an event or a label that has none of its own.
func TestMap_recordTime(t *testing.T) {
	set := newSet(t, maxResults, `
  - name: seen
    topics: [events]
    event: {type: seen, time: =body.at, entity: {type: user, id: '="u1"'}}
  - name: known
    topics: [labels]
    label: {name: known, time: =body.at, entity: {type: user, id: '="u1"'}, value: 1}
`)
	first, last := time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(9999, 12, 31, 23, 59, 59, 999_000_000, time.UTC)
	for _, tt := range []struct {
		name    string
		at      time.Time
		body    string
		outcome Outcome
	}{
		{"first moment", first, `{}`, Processed},
		{"before the first moment", first.Add(-time.Millisecond), `{}`, Failed},
		{"last moment", last, `{}`, Processed},
		{"after the last moment", last.Add(time.Millisecond), `{}`, Failed},
		// A source gives the time in the zone of the server.
		{"first moment in the west", first.In(time.FixedZone("", -60*60)), `{}`, Processed},
		{"last moment in the east", last.In(time.FixedZone("", 60*60)), `{}`, Processed},
		{"smallest timestamp", time.UnixMilli(math.MinInt64), `{}`, Failed},
		{"largest timestamp", time.UnixMilli(math.MaxInt64), `{}`, Failed},
		{"the body has a time", time.UnixMilli(math.MaxInt64), `{"at": "2026-03-03"}`, Processed},
	} {
		for topic, path := range map[string]string{"events": "event.time", "labels": "label.time"} {
			t.Run(tt.name+" of "+topic, func(t *testing.T) {
				record := recordOf(tt.body)
				record.Topic, record.Time = topic, tt.at
				got := set.Map(record)
				if got.Outcome != tt.outcome {
					t.Fatalf("outcome %d, want %d, error %v", got.Outcome, tt.outcome, got.Err)
				}
				if tt.outcome == Failed && !strings.Contains(got.Err.Error(), path) {
					t.Errorf("the error %q does not name %s", got.Err, path)
				}
			})
		}
	}
}

func TestMap_order(t *testing.T) {
	set := newSet(t, maxResults, `
  - name: late
    topics: [t]
    foreach: body.items
    event: {type: seen, entity: {type: user, id: =item}}
    label: {name: known, entity: {type: user, id: =item}, value: 1}
  - name: early
    topics: ["*"]
    label: {name: known, entity: {type: user, id: '="last"'}, value: 0}
`)
	got := set.Map(recordOf(`{"items": ["b", "a"]}`))
	var order []string
	for _, item := range got.Items {
		if item.Event != nil {
			order = append(order, "event of "+item.Event.Route+" about "+item.Event.Entity.ID)
		} else {
			order = append(order, "label of "+item.Label.By+" about "+item.Label.Entity.ID)
		}
	}
	want := []string{
		"event of late about b", "label of late about b",
		"event of late about a", "label of late about a",
		"label of early about last",
	}
	if !reflect.DeepEqual(order, want) {
		t.Errorf("got  %q\nwant %q", order, want)
	}
}

func TestMap_outcome(t *testing.T) {
	const mapping = "    event: {type: seen, entity: {type: user, id: '=str(1)'}}\n"
	tests := []struct {
		name   string
		routes string
		topic  string
		body   string
		want   Outcome
		items  int
	}{
		{name: "no routes", routes: "  []\n", topic: "t", body: "{}", want: Skipped},
		{name: "route of another source", routes: "  - name: r\n    source: http\n    topics: [t]\n" + mapping, topic: "t", body: "{}", want: Skipped},
		{name: "route of this source", routes: "  - name: r\n    source: main\n    topics: [t]\n" + mapping, topic: "t", body: "{}", want: Processed, items: 1},
		{name: "another topic", routes: "  - name: r\n    topics: [t, u]\n" + mapping, topic: "tt", body: "{}", want: Skipped},
		{name: "second topic of the list", routes: "  - name: r\n    topics: [t, u]\n" + mapping, topic: "u", body: "{}", want: Processed, items: 1},
		{name: "topic by a pattern", routes: "  - name: r\n    topics: [\"orders.*\"]\n" + mapping, topic: "orders.eu.paid", body: "{}", want: Processed, items: 1},
		{name: "broken body without a route", routes: "  - name: r\n    topics: [u]\n" + mapping, topic: "t", body: "{", want: Skipped},
		{name: "empty body", routes: "  - name: r\n    topics: [t]\n" + mapping, topic: "t", body: "", want: Skipped},
		{name: "when is false", routes: "  - name: r\n    topics: [t]\n    when: body.on\n" + mapping, topic: "t", body: `{"on": false}`, want: Skipped},
		{name: "when is nil", routes: "  - name: r\n    topics: [t]\n    when: body.on\n" + mapping, topic: "t", body: `{}`, want: Skipped},
		{name: "one when of two is true", routes: "  - name: r\n    topics: [t]\n    when: body.on\n" + mapping + "  - name: q\n    topics: [t]\n    when: not body.on\n" + mapping, topic: "t", body: `{"on": false}`, want: Processed, items: 1},
		{name: "two routes fire", routes: "  - name: r\n    topics: [t]\n" + mapping + "  - name: q\n    topics: [\"*\"]\n" + mapping, topic: "t", body: `{}`, want: Processed, items: 2},
		{name: "foreach over an empty array", routes: "  - name: r\n    topics: [t]\n    foreach: body.items\n" + mapping, topic: "t", body: `{"items": []}`, want: Processed},
		{name: "foreach over nil", routes: "  - name: r\n    topics: [t]\n    foreach: body.items\n" + mapping, topic: "t", body: `{}`, want: Processed},
		{name: "foreach over the strings of split", routes: "  - name: r\n    topics: [t]\n    foreach: split(body.items, \",\")\n" + mapping, topic: "t", body: `{"items": "a,b,c"}`, want: Processed, items: 3},
		{name: "foreach over a range", routes: "  - name: r\n    topics: [t]\n    foreach: 1..4\n" + mapping, topic: "t", body: `{}`, want: Processed, items: 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			record := recordOf(tt.body)
			record.Topic = tt.topic
			got := newSet(t, maxResults, tt.routes).Map(record)
			if got.Outcome != tt.want || len(got.Items) != tt.items || got.Err != nil {
				t.Errorf("outcome %d with %d items and error %v, want %d with %d items", got.Outcome, len(got.Items), got.Err, tt.want, tt.items)
			}
		})
	}
}

// goodRoute always gives an event. It stands before the route that fails: its
// item must not survive that failure.
const goodRoute = `
  - name: good
    topics: [t]
    event: {type: seen, entity: {type: user, id: '="u1"'}}
`

func TestMap_failure(t *testing.T) {
	const (
		user  = "entity: {type: user, id: =body.id}"
		ev    = "    event: {type: seen, " + user + "}\n"
		start = "  - name: bad\n    topics: [t]\n"
	)
	tests := []struct {
		name  string
		route string
		body  string
		// field and text are the place of the error and a part of its
		// reason.
		field string
		text  string
	}{
		{name: "body is not JSON", route: start + ev, body: `{"id": `, field: "body", text: "unexpected EOF"},
		{name: "two documents", route: start + ev, body: `{} {}`, field: "body", text: "more than one document"},
		{name: "body of blanks", route: start + ev, body: "  \n", field: "body", text: "EOF"},
		{name: "when does not evaluate", route: start + "    when: body.id > 1\n" + ev, body: `{"id": "u"}`, field: "when", text: "evaluate"},
		{name: "when is not a boolean", route: start + "    when: body.id\n" + ev, body: `{"id": "u"}`, field: "when", text: "not a boolean"},
		{name: "foreach does not evaluate", route: start + "    foreach: body.id.items.all\n" + ev, body: `{"id": 1}`, field: "foreach", text: "evaluate"},
		{name: "foreach over an object", route: start + "    foreach: body.items\n" + ev, body: `{"id": 1, "items": {"a": 1}}`, field: "foreach", text: "expected an array"},
		{name: "foreach over a string", route: start + "    foreach: body.items\n" + ev, body: `{"id": 1, "items": "ab"}`, field: "foreach", text: "expected an array"},
		{name: "a field does not evaluate", route: start + "    event: {type: seen, " + user + ", attrs: {a: '=int(body.a)'}}\n", body: `{"id": 1, "a": "x"}`, field: "event.attrs.a", text: "evaluate"},
		{name: "one element fails", route: start + "    foreach: body.items\n    event: {type: seen, entity: {type: user, id: =item}}\n", body: `{"items": ["a", null]}`, field: "event.entity.id", text: "is required"},
		{name: "event type is nil", route: start + "    event: {type: =body.type, " + user + "}\n", body: `{"id": 1}`, field: "event.type", text: "is required"},
		{name: "event type is a number", route: start + "    event: {type: =body.id, " + user + "}\n", body: `{"id": 1}`, field: "event.type", text: "expected a string"},
		{name: "entity type is empty", route: start + "    event: {type: seen, entity: {type: =body.type, id: =body.id}}\n", body: `{"id": 1, "type": ""}`, field: "event.entity.type", text: "is required"},
		{name: "entity ID is nil", route: start + ev, body: `{}`, field: "event.entity.id", text: "is required"},
		{name: "entity ID is an array", route: start + ev, body: `{"id": [1]}`, field: "event.entity.id", text: "expected a string or a number"},
		{name: "entity ID is an object", route: start + ev, body: `{"id": {"a": 1}}`, field: "event.entity.id", text: "expected a string or a number"},
		{name: "entity ID is NaN", route: start + "    event: {type: seen, entity: {type: user, id: '=body.id / 0'}}\n", body: `{"id": 0}`, field: "event.entity.id", text: "finite"},
		{name: "event ID is a boolean", route: start + "    event: {id: =body.ok, type: seen, " + user + "}\n", body: `{"id": 1, "ok": true}`, field: "event.id", text: "expected a string or a number"},
		{name: "event time does not parse", route: start + "    event: {time: =body.at, type: seen, " + user + "}\n", body: `{"id": 1, "at": "yesterday"}`, field: "event.time", text: ""},
		{name: "event time is a time of the language", route: start + "    event: {time: '=date(body.at)', type: seen, " + user + "}\n", body: `{"id": 1, "at": "2026-03-03"}`, field: "event.time", text: ".UnixMilli()"},
		{name: "attribute is infinite", route: start + "    event: {type: seen, " + user + ", attrs: {a: '=body.id / 0'}}\n", body: `{"id": 1}`, field: "event.attrs.a", text: "finite"},
		{name: "link is an array", route: start + "    event: {type: seen, " + user + ", links: {ip: =body.ip}}\n", body: `{"id": 1, "ip": []}`, field: "event.links.ip", text: "expected a string or a number"},
		{name: "label name is nil", route: start + "    label: {name: =body.name, value: 1, " + user + "}\n", body: `{"id": 1}`, field: "label.name", text: "is required"},
		{name: "label entity type is nil", route: start + "    label: {name: known, value: 1, entity: {type: =body.type, id: =body.id}}\n", body: `{"id": 1}`, field: "label.entity.type", text: "is required"},
		{name: "label entity ID is nil", route: start + "    label: {name: known, value: 1, " + user + "}\n", body: `{}`, field: "label.entity.id", text: "is required"},
		{name: "label value is nil", route: start + "    label: {name: known, value: =body.v, " + user + "}\n", body: `{"id": 1}`, field: "label.value", text: "is required"},
		{name: "label value is 2", route: start + "    label: {name: known, value: =body.v, " + user + "}\n", body: `{"id": 1, "v": 2}`, field: "label.value", text: "1 or 0"},
		{name: "label value is a boolean", route: start + "    label: {name: known, value: =body.v, " + user + "}\n", body: `{"id": 1, "v": true}`, field: "label.value", text: "1 or 0"},
		{name: "label reason is an array", route: start + "    label: {name: known, value: 1, reason: =body.r, " + user + "}\n", body: `{"id": 1, "r": ["a"]}`, field: "label.reason", text: "expected a string"},
		{name: "label time does not parse", route: start + "    label: {name: known, value: 1, time: =body.at, " + user + "}\n", body: `{"id": 1, "at": true}`, field: "label.time", text: ""},
		{name: "label fails after its event", route: start + "    event: {type: seen, " + user + "}\n    label: {name: known, value: =body.v, " + user + "}\n", body: `{"id": 1}`, field: "label.value", text: "is required"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := newSet(t, maxResults, goodRoute+tt.route).Map(recordOf(tt.body))
			if got.Outcome != Failed || got.Err == nil {
				t.Fatalf("outcome %d, error %v, want a failure", got.Outcome, got.Err)
			}
			if len(got.Items) != 0 {
				t.Errorf("a failed record gave %d items", len(got.Items))
			}
			route := "bad"
			if tt.field == "body" {
				route = ""
			}
			if got.Err.Route != route || got.Err.Field != tt.field {
				t.Errorf("failed on route %q, field %q, want %q, %q: %v", got.Err.Route, got.Err.Field, route, tt.field, got.Err)
			}
			if text := got.Err.Error(); !strings.HasPrefix(text, tt.field+": ") || !strings.Contains(text, tt.text) {
				t.Errorf("error %q does not start with %q or hold %q", text, tt.field, tt.text)
			}
		})
	}
}

func TestMap_resultLimit(t *testing.T) {
	const (
		ev    = "    event: {type: seen, entity: {type: user, id: '=str(1)'}}\n"
		label = "    label: {name: known, value: 1, entity: {type: user, id: '=str(1)'}}\n"
		each  = "    foreach: body.items\n"
		start = "  - name: r\n    topics: [t]\n"
		next  = "  - name: q\n    topics: [t]\n"
	)
	tests := []struct {
		name   string
		limit  int
		routes string
		items  int
		// want is the number of items, or 0 for a failure on route and
		// field.
		want  int
		route string
		field string
	}{
		{name: "events at the limit", limit: 3, routes: start + each + ev, items: 3, want: 3},
		{name: "events over the limit", limit: 3, routes: start + each + ev, items: 4, route: "r", field: "foreach"},
		{name: "events and labels at the limit", limit: 4, routes: start + each + ev + label, items: 2, want: 4},
		{name: "events and labels over the limit", limit: 4, routes: start + each + ev + label, items: 3, route: "r", field: "foreach"},
		{name: "routes together at the limit", limit: 3, routes: start + each + ev + next + ev, items: 2, want: 3},
		{name: "routes together over the limit", limit: 3, routes: start + each + ev + next + ev, items: 3, route: "q"},
		{name: "event and label over the limit", limit: 1, routes: start + ev + label, route: "r"},
		{name: "a million elements", limit: maxResults, routes: start + "    foreach: 1..900000\n" + ev, route: "r", field: "foreach"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := `{"items": [` + strings.TrimSuffix(strings.Repeat("1,", tt.items), ",") + `]}`
			got := newSet(t, tt.limit, tt.routes).Map(recordOf(body))
			if tt.want > 0 {
				if got.Outcome != Processed || len(got.Items) != tt.want {
					t.Errorf("outcome %d with %d items, error %v, want %d items", got.Outcome, len(got.Items), got.Err, tt.want)
				}
				return
			}
			if got.Outcome != Failed || len(got.Items) != 0 {
				t.Fatalf("outcome %d with %d items, want a failure", got.Outcome, len(got.Items))
			}
			if got.Err.Route != tt.route || got.Err.Field != tt.field || !strings.Contains(got.Err.Error(), "engine.max_batch") {
				t.Errorf("failed on route %q, field %q: %v", got.Err.Route, got.Err.Field, got.Err)
			}
		})
	}
}

// TestMap_valueLimit goes over the fields whose length the mapping limits: they
// become parts of keys of the storage.
func TestMap_valueLimit(t *testing.T) {
	const (
		evStart    = "  - name: r\n    topics: [t]\n    event: "
		labelStart = "  - name: r\n    topics: [t]\n    label: "
	)
	fields := []struct {
		field string
		route string
		limit int
		read  func(Item) string
	}{
		{field: "event.entity.id", limit: 64_000, route: evStart + "{type: seen, entity: {type: user, id: =body.v}}\n", read: func(i Item) string { return i.Event.Entity.ID }},
		{field: "event.links.ip", limit: 64_000, route: evStart + "{type: seen, entity: {type: user, id: '=str(1)'}, links: {ip: =body.v}}\n", read: func(i Item) string { return i.Event.Links["ip"] }},
		{field: "event.entity.type", limit: 255, route: evStart + "{type: seen, entity: {type: =body.v, id: '=str(1)'}}\n", read: func(i Item) string { return i.Event.Entity.Type }},
		{field: "label.entity.id", limit: 64_000, route: labelStart + "{name: known, value: 1, entity: {type: user, id: =body.v}}\n", read: func(i Item) string { return i.Label.Entity.ID }},
		{field: "label.entity.type", limit: 255, route: labelStart + "{name: known, value: 1, entity: {type: =body.v, id: '=str(1)'}}\n", read: func(i Item) string { return i.Label.Entity.Type }},
		{field: "label.name", limit: 255, route: labelStart + "{name: =body.v, value: 1, entity: {type: user, id: '=str(1)'}}\n", read: func(i Item) string { return i.Label.Name }},
	}
	for _, f := range fields {
		set := newSet(t, maxResults, f.route)
		values := []struct {
			name  string
			value string
			// size is what the value takes in a key, escaped.
			size int
		}{
			{name: "at the limit", value: strings.Repeat("a", f.limit), size: f.limit},
			{name: "over the limit", value: strings.Repeat("a", f.limit+1), size: f.limit + 1},
			{name: "at the limit after escaping", value: strings.Repeat("/", f.limit/3) + strings.Repeat("a", f.limit%3), size: f.limit},
			{name: "over the limit after escaping", value: strings.Repeat("/", f.limit/3) + strings.Repeat("a", f.limit%3+1), size: f.limit + 1},
			{name: "far over the limit after escaping", value: strings.Repeat("%", f.limit), size: 3 * f.limit},
		}
		for _, v := range values {
			t.Run(f.field+" "+v.name, func(t *testing.T) {
				got := set.Map(recordOf(`{"v": "` + v.value + `"}`))
				if v.size <= f.limit {
					if got.Outcome != Processed || len(got.Items) != 1 {
						t.Fatalf("outcome %d with %d items: %v", got.Outcome, len(got.Items), got.Err)
					}
					if f.read(got.Items[0]) != v.value {
						t.Errorf("the value came through changed")
					}
					return
				}
				if got.Outcome != Failed || len(got.Items) != 0 {
					t.Fatalf("outcome %d with %d items, want a failure", got.Outcome, len(got.Items))
				}
				text := got.Err.Error()
				if got.Err.Route != "r" || got.Err.Field != f.field {
					t.Errorf("failed on route %q, field %q, want r, %q", got.Err.Route, got.Err.Field, f.field)
				}
				for _, want := range []string{f.field, fmt.Sprint(v.size), fmt.Sprint(f.limit)} {
					if !strings.Contains(text, want) {
						t.Errorf("error %.200q does not name %s", text, want)
					}
				}
				if strings.Contains(text, v.value[:50]) {
					t.Errorf("error quotes the value: %.200q", text)
				}
			})
		}
	}
}

func TestMap_attributes(t *testing.T) {
	set := newSet(t, maxResults, `
  - name: r
    topics: [t]
    event:
      type: seen
      entity: {type: user, id: =body.id}
      attrs:
        text: =body.text
        empty: =body.empty
        none: =body.none
        whole: =body.whole
        part: =body.part
        yes: =body.yes
        list: =body.list
        object: =body.object
        words: =split(body.text, " ")
        literal: 5
        moment: '=date("2026-03-03").UnixMilli()'
      links:
        number: =body.whole
        fraction: =body.part
        text: =body.text
        empty: =body.empty
        none: =body.none
`)
	got := eventsOf(t, set.Map(recordOf(`{"id": 9007199254740993, "text": "a b", "empty": "", "whole": 7, "part": 0.5, "yes": true, "list": [1, null, "x"], "object": {"k": [2.5]}}`)))
	if len(got) != 1 {
		t.Fatalf("got %d events, want 1", len(got))
	}
	if got[0].Entity.ID != "9007199254740993" {
		t.Errorf("entity ID %q", got[0].Entity.ID)
	}
	attrs := map[string]any{
		"text": "a b", "empty": "", "whole": int64(7), "part": 0.5, "yes": true,
		"list": []any{int64(1), nil, "x"}, "object": map[string]any{"k": []any{2.5}},
		"words": []string{"a", "b"}, "literal": int64(5),
		"moment": time.Date(2026, 3, 3, 0, 0, 0, 0, time.UTC).UnixMilli(),
	}
	if !reflect.DeepEqual(got[0].Attrs, attrs) {
		t.Errorf("attributes\ngot  %#v\nwant %#v", got[0].Attrs, attrs)
	}
	links := map[string]string{"number": "7", "fraction": "0.5", "text": "a b"}
	if !reflect.DeepEqual(got[0].Links, links) {
		t.Errorf("links\ngot  %v\nwant %v", got[0].Links, links)
	}
}

func TestMap_attributeNotJSON(t *testing.T) {
	tests := []struct {
		name string
		expr string
		text string
	}{
		{name: "time", expr: `date(body.at)`, text: ".UnixMilli()"},
		{name: "duration", expr: `duration("1h")`, text: ".Seconds()"},
		{name: "difference of times", expr: `date(body.at) - date(body.at)`, text: ".Seconds()"},
		{name: "NaN", expr: `body.zero / body.zero`, text: "finite"},
		{name: "infinity", expr: `1 / body.zero`, text: "finite"},
		{name: "minus infinity", expr: `-1 / body.zero`, text: "finite"},
		{name: "NaN in an array", expr: `[1, body.zero / body.zero]`, text: "finite"},
		{name: "NaN in an object of an array", expr: `[{"a": {"b": body.zero / body.zero}}]`, text: "finite"},
		{name: "time in an object", expr: `{"at": date(body.at)}`, text: ".UnixMilli()"},
		{name: "groups", expr: `groupBy([1, 2], # % 2)`, text: "expected a value of JSON"},
		// A method without its call is a function.
		{name: "function", expr: `coalesce(date(body.at)).Unix`, text: "expected a value of JSON"},
		{name: "function in an object", expr: `{"at": coalesce(date(body.at)).Unix}`, text: "expected a value of JSON"},
		{name: "function in an array", expr: `[body.at, coalesce(date(body.at)).Unix]`, text: "expected a value of JSON"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			set := newSet(t, maxResults, "  - name: r\n    topics: [t]\n    event:\n      type: seen\n      entity: {type: user, id: '=str(1)'}\n      attrs:\n        a: '="+tt.expr+"'\n")
			got := set.Map(recordOf(`{"at": "2026-03-03", "zero": 0}`))
			if got.Outcome != Failed || got.Err.Field != "event.attrs.a" || !strings.Contains(got.Err.Error(), tt.text) {
				t.Errorf("outcome %d, error %v, want a failure that holds %q", got.Outcome, got.Err, tt.text)
			}
		})
	}
}

// TestMap_attributeNotJSONLate has a wrong value that comes after many good ones
// or beside parts that passed already.
func TestMap_attributeNotJSONLate(t *testing.T) {
	const route = "  - name: r\n    topics: [t]\n    foreach: body.list\n    event:\n      type: seen\n      entity: {type: user, id: '=str(1)'}\n      attrs:\n"
	tests := []struct {
		name  string
		attrs string
	}{
		// The value of each element is a new one, and only the last is
		// wrong.
		{"in the last object", `a: '={"n": 1 / item}'`},
		{"in the last array", `a: '=[1 / item]'`},
		{"function in the last object", `a: '={"n": item == 0 ? coalesce(date(body.at)).Unix : body}'`},
		{"beside what passed", "all: =body\n        a: '={\"all\": body, \"at\": coalesce(date(body.at)).Unix}'"},
		{"in an array of what passed", "all: =body\n        a: '=[body, body.list, date(body.at)]'"},
	}
	list := strings.Repeat("1, ", maxResults-1) + "0"
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := newSet(t, maxResults, route+"        "+tt.attrs+"\n").Map(recordOf(`{"at": "2026-03-03", "list": [` + list + `]}`))
			if got.Outcome != Failed || got.Err.Field != "event.attrs.a" {
				t.Errorf("outcome %d with %d items, error %v, want a failure of event.attrs.a", got.Outcome, len(got.Items), got.Err)
			}
		})
	}
}

// TestJSONCheck_once changes values that passed, which the language never does:
// a wrong value put there is not found, so the part was not walked over again.
func TestJSONCheck_once(t *testing.T) {
	wrong := math.NaN()
	object := map[string]any{"a": int64(1)}
	list := []any{object, int64(1), int64(2), int64(3)}
	check := newJSONCheck()
	if err := check.value(list[:2]); err != nil {
		t.Fatalf("check: %v", err)
	}
	object["a"], list[1] = wrong, wrong
	for name, value := range map[string]any{
		"the same array": list[:2], "a part of it": list[:1], "a longer one": list[:3], "its object": object, "a new array of them": []any{object, list[:2]},
	} {
		if err := check.value(value); err != nil {
			t.Errorf("%s is walked over again: %v", name, err)
		}
	}
	// What did not pass yet is found.
	list[3] = wrong
	if err := check.value(list); err == nil {
		t.Error("the end of a longer array is not looked at")
	}
	if err := check.value(map[string]any{"new": wrong}); err == nil {
		t.Error("a new object is not looked at")
	}
}

// TestMap_sharedBody gives the whole body to the event of every element. That
// must not cost a walk over the body for each of them: the time is compared with
// that of a route that gives a small part of the same body.
func TestMap_sharedBody(t *testing.T) {
	const events = 1000
	body := `{"list": [` + strings.Repeat("1, ", events-1) + `1], "small": [1], "rest": [` + strings.Repeat("[1], ", 50_000) + `1]}`
	timeOf := func(attr string) time.Duration {
		set := newSet(t, maxResults, "  - name: r\n    topics: [t]\n    foreach: body.list\n    event: {type: seen, entity: {type: user, id: =item}, attrs: {x: ="+attr+"}}\n")
		best := time.Duration(math.MaxInt64)
		// A pause of the machine makes a time longer, never shorter.
		for range 3 {
			started := time.Now()
			if got := len(eventsOf(t, set.Map(recordOf(body)))); got != events {
				t.Fatalf("%d events, want %d", got, events)
			}
			best = min(best, time.Since(started))
		}
		return best
	}
	small, whole := timeOf("body.small"), timeOf("body")
	// One walk is less than the decoding of the body, and a thousand of them
	// are more than a hundred times that.
	if whole > 20*small {
		t.Errorf("the whole body takes %v, a small part of it %v", whole, small)
	}
}

// TestMap_hostileBody feeds bodies the routes do not expect: none of them may
// stop the process.
func TestMap_hostileBody(t *testing.T) {
	set := newSet(t, maxResults, exampleRoutes+`
  - name: each
    topics: [shop.orders]
    foreach: body.items
    event: {type: seen, entity: {type: user, id: =item.id}, attrs: {all: =item}}
`)
	bodies := []string{
		"null", "0", `""`, `"text"`, "[]", "{}", "[[[]]]", "true", "{", "\x00", "\xff\xfe", "1e999",
		`{"type": "order_created"}`,
		`{"type": "order_created", "payload": 5}`,
		`{"type": "order_created", "payload": {"items": {"0": 1}}}`,
		`{"type": "order_created", "payload": {"items": [null]}}`,
		`{"items": [null, 1, "a", [], {}]}`,
		`{"items": ` + strings.Repeat("[", 9000) + strings.Repeat("]", 9000) + `}`,
		`{"items": [{"id": 1, "all": ` + strings.Repeat(`{"a":`, 9000) + "1" + strings.Repeat("}", 9000) + `}]}`,
	}
	for i, body := range bodies {
		record := recordOf(body)
		record.Topic = "shop.orders"
		got := set.Map(record)
		if got.Outcome != Processed && got.Outcome != Skipped && got.Outcome != Failed {
			t.Errorf("body %d: no outcome", i)
		}
		if (got.Outcome == Failed) != (got.Err != nil) || (got.Outcome != Processed && len(got.Items) > 0) {
			t.Errorf("body %d: outcome %d with error %v and %d items", i, got.Outcome, got.Err, len(got.Items))
		}
	}
}

func TestMap_concurrent(t *testing.T) {
	set := newSet(t, maxResults, `
  - name: each
    topics: [t]
    foreach: body.items
    event: {type: seen, entity: {type: user, id: =item}, attrs: {of: =body.of}}
`)
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 200 {
				of := fmt.Sprintf("%d-%d", worker, i)
				got := set.Map(recordOf(`{"of": "` + of + `", "items": ["a", "b"]}`))
				if len(got.Items) != 2 || got.Items[0].Event.Attrs["of"] != of || got.Items[1].Event.Entity.ID != "b" {
					t.Errorf("record %s gave %+v", of, got.Items)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestError_logHasNoText(t *testing.T) {
	set := newSet(t, maxResults, "  - name: r\n    topics: [t]\n    event: {type: seen, entity: {type: user, id: '=str(1)'}, attrs: {amount: '=int(body.amount)'}}\n")
	got := set.Map(recordOf(`{"amount": "notable-value"}`))
	if got.Err == nil || !strings.Contains(got.Err.Error(), "notable-value") {
		t.Fatalf("the test needs an error that cites the value, here is %v", got.Err)
	}
	var out bytes.Buffer
	slog.New(slog.NewJSONHandler(&out, nil)).Error("record failed", slog.Any("error", got.Err))
	line := out.String()
	if strings.Contains(line, "notable-value") || strings.Contains(line, "evaluate") {
		t.Errorf("the log has the text of the error: %s", line)
	}
	if !strings.Contains(line, `"route":"r"`) || !strings.Contains(line, `"field":"event.attrs.amount"`) {
		t.Errorf("the log has no route or field: %s", line)
	}
}

func TestNew_error(t *testing.T) {
	set, value := func(raw any) config.Value { return config.Value{Set: true, Raw: raw} }, "=nothing"
	entity := config.EntityMapping{Type: set("user"), ID: set("1")}
	tests := []struct {
		name  string
		route config.Route
		want  string
	}{
		{name: "when", route: config.Route{Name: "r", When: "nothing"}, want: "route r: when: "},
		{name: "foreach", route: config.Route{Name: "r", Foreach: "nothing"}, want: "route r: foreach: "},
		{name: "attribute", route: config.Route{Name: "r", Event: &config.EventMapping{Type: set("seen"), Entity: entity, Attrs: []config.NamedValue{{Name: "a", Value: set(value)}}}}, want: "route r: event.attrs.a: "},
		{name: "label", route: config.Route{Name: "r", Label: &config.LabelMapping{Name: set("known"), Entity: entity, Value: set(value)}}, want: "route r: label.value: "},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := New([]config.Route{tt.route}, maxResults)
			if err == nil || !strings.HasPrefix(err.Error(), tt.want) {
				t.Errorf("error %v, want one that starts with %q", err, tt.want)
			}
		})
	}
}
