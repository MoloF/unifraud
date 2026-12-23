package route

import (
	"log/slog"

	"github.com/MoloF/unifraud/internal/event"
)

// Outcome is what became of a record. A record has exactly one.
type Outcome int

const (
	// Processed means a route fired. The record may still give no items: the
	// array of its foreach was empty.
	Processed Outcome = iota + 1
	// Skipped means no route is concerned: none takes the record, no
	// condition is true, or the body is empty.
	Skipped
	// Failed means a route takes the record, but the record could not be
	// brought to events and labels.
	Failed
)

// Result is what the routes made of one record: all of it or nothing.
type Result struct {
	Outcome Outcome
	// Items are the events and labels in the order of the routes in the
	// config, then of the elements of foreach, an event before a label.
	Items []Item
	// Err tells why the record is Failed; it is nil for other outcomes.
	Err *Error
}

// Item is an event or a label: exactly one of the two is set.
type Item struct {
	Event *event.Event
	Label *event.Label
}

// Error tells on which route and field a record failed.
//
// Its text may hold values of the record, which an expression cites when it
// does not evaluate. So the text goes to the storage with the record and never
// to the log: logged as a value of slog, an Error gives only its route and
// field.
type Error struct {
	// Route is the name of the route, empty when the body did not decode: it
	// is decoded once for all routes.
	Route string
	// Field is the place in the route, such as "when" or "event.entity.id".
	// It is "body" for a body that did not decode and empty for an error of
	// the route as a whole.
	Field string
	Err   error
}

// Error returns the field and the reason. The name of the route is not in the
// text: it is kept beside it.
func (e *Error) Error() string {
	if e.Field == "" {
		return e.Err.Error()
	}
	return e.Field + ": " + e.Err.Error()
}

// Unwrap returns the reason.
func (e *Error) Unwrap() error {
	return e.Err
}

// LogValue gives the log the route and the field.
func (e *Error) LogValue() slog.Value {
	return slog.GroupValue(slog.String("route", e.Route), slog.String("field", e.Field))
}
