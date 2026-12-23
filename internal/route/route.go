package route

import (
	"fmt"
	"reflect"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/exprx"
)

// Set is the routes of a config, compiled. It does not change and is safe for
// concurrent use.
type Set struct {
	routes []compiled
	// maxResults is how many events and labels one record may give.
	maxResults int
}

// compiled is a route ready to map records.
type compiled struct {
	source *config.Route
	// when and foreach are nil when the route has none.
	when    *exprx.Program
	foreach *exprx.Program
	// event and label are nil when the route has no such mapping.
	event *eventMapping
	label *labelMapping
}

// New compiles the routes of a checked config. maxResults is engine.max_batch:
// a record that would give more events and labels fails, for its writes might
// not fit into one transaction of the storage.
func New(routes []config.Route, maxResults int) (*Set, error) {
	set := &Set{routes: make([]compiled, 0, len(routes)), maxResults: maxResults}
	for i := range routes {
		route, err := compile(&routes[i])
		if err != nil {
			return nil, fmt.Errorf("route %s: %w", routes[i].Name, err)
		}
		set.routes = append(set.routes, route)
	}
	return set, nil
}

func compile(source *config.Route) (compiled, error) {
	route := compiled{source: source}
	var err error
	if source.When != "" {
		if route.when, err = exprx.Compile(source.When, exprx.ScopeRecord, nil); err != nil {
			return compiled{}, fmt.Errorf("when: %w", err)
		}
	}
	if source.Foreach != "" {
		if route.foreach, err = exprx.Compile(source.Foreach, exprx.ScopeRecord, nil); err != nil {
			return compiled{}, fmt.Errorf("foreach: %w", err)
		}
	}
	if source.Event != nil {
		if route.event, err = compileEvent(source.Event); err != nil {
			return compiled{}, err
		}
	}
	if source.Label != nil {
		if route.label, err = compileLabel(source.Label); err != nil {
			return compiled{}, err
		}
	}
	return route, nil
}

// Map passes a record through the routes. Every route that takes the record
// gives its items; an error of any of them leaves the record without a single
// item, so that a corrected record can be sent again as a whole.
func (s *Set) Map(record event.Record) Result {
	var taking []*compiled
	for i := range s.routes {
		if s.routes[i].takes(&record) {
			taking = append(taking, &s.routes[i])
		}
	}
	// The body is decoded only for a route: a topic without one may hold
	// anything.
	if len(taking) == 0 || len(record.Value) == 0 {
		return Result{Outcome: Skipped}
	}
	body, err := exprx.DecodeJSON(record.Value)
	if err != nil {
		return failed(&Error{Field: "body", Err: err})
	}
	vars := exprx.VarsOfRecord(record, body, nil)

	fired := false
	check := newJSONCheck()
	var items []Item
	for _, route := range taking {
		if route.when != nil {
			ok, err := route.when.EvalBool(&vars)
			if err != nil {
				return failed(route.fail("when", err))
			}
			if !ok {
				continue
			}
		}
		fired = true
		var failure *Error
		if items, failure = s.apply(route, &record, vars, check, items); failure != nil {
			return failed(failure)
		}
	}
	if !fired {
		return Result{Outcome: Skipped}
	}
	return Result{Outcome: Processed, Items: items}
}

func failed(err *Error) Result {
	return Result{Outcome: Failed, Err: err}
}

// takes reports whether the route is for the records of this source and topic.
func (c *compiled) takes(record *event.Record) bool {
	if !c.source.TakesFrom(record.Source) {
		return false
	}
	for _, pattern := range c.source.Topics {
		if config.MatchGlob(pattern, record.Topic) {
			return true
		}
	}
	return false
}

func (c *compiled) fail(field string, err error) *Error {
	return &Error{Route: c.source.Name, Field: field, Err: err}
}

// apply adds the items a route that fired gives: once, or once for each
// element of foreach. vars is a copy, so the next route does not see the last
// element of this one.
func (s *Set) apply(route *compiled, record *event.Record, vars exprx.RecordVars, check *jsonCheck, items []Item) ([]Item, *Error) {
	defaultID := fmt.Sprintf("%s/%d/%d", record.Topic, record.Partition, record.Offset)
	if route.foreach == nil {
		if err := s.checkCount(len(items) + route.perPass()); err != nil {
			return nil, route.fail("", err)
		}
		return route.pass(record, &vars, check, defaultID, items)
	}
	value, err := route.foreach.Eval(&vars)
	if err != nil {
		return nil, route.fail("foreach", err)
	}
	if value == nil {
		return items, nil
	}
	// Beside the arrays of JSON the language makes arrays of its own types:
	// split gives strings, and a range gives integers.
	array := reflect.ValueOf(value)
	if array.Kind() != reflect.Slice {
		return nil, route.fail("foreach", fmt.Errorf("expected an array, here is a value of type %T", value))
	}
	// The number is known before the first element is mapped, so an array of
	// a million elements costs nothing.
	if err := s.checkCount(len(items) + array.Len()*route.perPass()); err != nil {
		return nil, route.fail("foreach", err)
	}
	for i := range array.Len() {
		vars.Item = array.Index(i).Interface()
		var failure *Error
		if items, failure = route.pass(record, &vars, check, fmt.Sprintf("%s#%d", defaultID, i), items); failure != nil {
			return nil, failure
		}
	}
	return items, nil
}

func (s *Set) checkCount(count int) error {
	if count > s.maxResults {
		return fmt.Errorf("the record gives %d events and labels or more, the limit is %d, engine.max_batch", count, s.maxResults)
	}
	return nil
}

// perPass is how many items one pass of the mapping gives.
func (c *compiled) perPass() int {
	count := 0
	if c.event != nil {
		count++
	}
	if c.label != nil {
		count++
	}
	return count
}

// pass evaluates the mappings of the route once.
func (c *compiled) pass(record *event.Record, vars *exprx.RecordVars, check *jsonCheck, defaultID string, items []Item) ([]Item, *Error) {
	if c.event != nil {
		ev, path, err := c.event.eval(vars, check, defaultID, record.Time)
		if err != nil {
			return nil, c.fail(path, err)
		}
		ev.Route = c.source.Name
		items = append(items, Item{Event: ev})
	}
	if c.label != nil {
		label, path, err := c.label.eval(vars, record.Time)
		if err != nil {
			return nil, c.fail(path, err)
		}
		label.Source, label.By = labelSource, c.source.Name
		items = append(items, Item{Label: label})
	}
	return items, nil
}
