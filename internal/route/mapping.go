package route

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"time"
	"unsafe"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/exprx"
)

// labelSource tells in a label that a route made it.
const labelSource = "route"

// field is one field of a mapping.
type field struct {
	// path is the place of the field in the route, for errors.
	path string
	// value is nil when the config does not set the field.
	value *exprx.Value
}

func (f *field) eval(vars *exprx.RecordVars) (any, error) {
	if f.value == nil {
		return nil, nil
	}
	return f.value.Eval(vars)
}

// text evaluates a field that holds a string.
func (f *field) text(vars *exprx.RecordVars, kind config.TextField) (string, error) {
	value, err := f.eval(vars)
	if err != nil {
		return "", err
	}
	return kind.Read(value)
}

// moment evaluates a field that holds a time; without a value it is the time
// of the record.
func (f *field) moment(vars *exprx.RecordVars, recordTime time.Time) (time.Time, error) {
	value, err := f.eval(vars)
	if err != nil {
		return time.Time{}, err
	}
	t, set, err := config.ReadTime(value)
	if err != nil {
		return time.Time{}, err
	}
	if !set {
		// The producer sets it, and it may be any number of milliseconds.
		if err := event.CheckYear(recordTime); err != nil {
			return time.Time{}, fmt.Errorf("the time of the record: %w", err)
		}
		return recordTime.UTC(), nil
	}
	return t, nil
}

// named is a field whose name the config chooses: an attribute or a link.
type named struct {
	name string
	field
}

// The eval of a mapping returns the path of the field that failed beside its
// error.

type entityMapping struct {
	typ field
	id  field
}

func (m *entityMapping) eval(vars *exprx.RecordVars) (entity event.Entity, path string, err error) {
	if entity.Type, err = m.typ.text(vars, config.FieldEntityType); err != nil {
		return event.Entity{}, m.typ.path, err
	}
	if entity.ID, err = m.id.text(vars, config.FieldEntityID); err != nil {
		return event.Entity{}, m.id.path, err
	}
	return entity, "", nil
}

type eventMapping struct {
	id     field
	time   field
	typ    field
	entity entityMapping
	attrs  []named
	links  []named
}

// eval returns the event; its route is set by the caller.
func (m *eventMapping) eval(vars *exprx.RecordVars, check *jsonCheck, defaultID string, recordTime time.Time) (ev *event.Event, path string, err error) {
	ev = &event.Event{
		Attrs: make(map[string]any, len(m.attrs)),
		Links: make(map[string]string, len(m.links)),
	}
	if ev.ID, err = m.id.text(vars, config.FieldEventID); err != nil {
		return nil, m.id.path, err
	}
	if ev.ID == "" {
		ev.ID = defaultID
	}
	if ev.Time, err = m.time.moment(vars, recordTime); err != nil {
		return nil, m.time.path, err
	}
	if ev.Type, err = m.typ.text(vars, config.FieldEventType); err != nil {
		return nil, m.typ.path, err
	}
	if ev.Entity, path, err = m.entity.eval(vars); err != nil {
		return nil, path, err
	}
	for i := range m.attrs {
		attr := &m.attrs[i]
		value, err := attr.eval(vars)
		if err == nil {
			err = check.value(value)
		}
		if err != nil {
			return nil, attr.path, err
		}
		// An attribute without a value is absent; an empty string is a
		// value.
		if value != nil {
			ev.Attrs[attr.name] = value
		}
	}
	for i := range m.links {
		link := &m.links[i]
		value, err := link.text(vars, config.FieldLink)
		if err != nil {
			return nil, link.path, err
		}
		if value != "" {
			ev.Links[link.name] = value
		}
	}
	return ev, "", nil
}

type labelMapping struct {
	name   field
	entity entityMapping
	value  field
	reason field
	time   field
}

// eval returns the label; its origin is set by the caller.
func (m *labelMapping) eval(vars *exprx.RecordVars, recordTime time.Time) (label *event.Label, path string, err error) {
	label = &event.Label{}
	if label.Name, err = m.name.text(vars, config.FieldLabelName); err != nil {
		return nil, m.name.path, err
	}
	if label.Entity, path, err = m.entity.eval(vars); err != nil {
		return nil, path, err
	}
	value, err := m.value.eval(vars)
	if err == nil {
		label.Value, err = config.ReadLabelValue(value)
	}
	if err != nil {
		return nil, m.value.path, err
	}
	if label.Reason, err = m.reason.text(vars, config.FieldReason); err != nil {
		return nil, m.reason.path, err
	}
	if label.Time, err = m.time.moment(vars, recordTime); err != nil {
		return nil, m.time.path, err
	}
	return label, "", nil
}

// jsonCheck finds what is not a value of JSON in the attributes of one record,
// at any depth. An expression can give such a value: a division gives NaN, and
// date gives a time.
//
// The events of a record may share its parts: with foreach, the whole body can
// be an attribute of each of a thousand events. So a map or an array that
// passed is not walked over again; values of the language do not change.
type jsonCheck struct {
	// passed are the maps and arrays that passed, by their addresses. With an
	// array goes the number of its first elements that did, for a longer
	// array may begin at the same address. The pointer keeps a value in
	// memory, so no other one gets its address while the record is mapped.
	passed map[unsafe.Pointer]int
}

func newJSONCheck() *jsonCheck {
	return &jsonCheck{passed: make(map[unsafe.Pointer]int)}
}

func (c *jsonCheck) value(value any) error {
	switch v := value.(type) {
	case nil, string, bool:
		return nil
	case map[string]any:
		return c.object(v)
	case time.Time:
		return errors.New("a time of the language of expressions is not a value of JSON: give it as a number, for example with .UnixMilli()")
	case time.Duration:
		return errors.New("a duration of the language of expressions is not a value of JSON: give it as a number, for example with .Seconds()")
	}
	if number, ok := exprx.ToFloat(value); ok {
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return errors.New("expected a finite number")
		}
		return nil
	}
	// The language makes arrays of its own types, see apply.
	if list := reflect.ValueOf(value); list.Kind() == reflect.Slice {
		return c.array(list)
	}
	return fmt.Errorf("expected a value of JSON, here is a value of type %T", value)
}

func (c *jsonCheck) object(object map[string]any) error {
	address := reflect.ValueOf(object).UnsafePointer()
	if _, ok := c.passed[address]; ok {
		return nil
	}
	for _, item := range object {
		if err := c.value(item); err != nil {
			return err
		}
	}
	c.passed[address] = len(object)
	return nil
}

func (c *jsonCheck) array(list reflect.Value) error {
	address := list.UnsafePointer()
	for i := c.passed[address]; i < list.Len(); i++ {
		if err := c.value(list.Index(i).Interface()); err != nil {
			return err
		}
	}
	c.passed[address] = max(c.passed[address], list.Len())
	return nil
}

// fieldCompiler compiles the fields of a mapping and keeps the first error, so
// that a mapping reads as a list of its fields.
type fieldCompiler struct {
	err error
}

func (c *fieldCompiler) field(path string, source config.Value) field {
	result := field{path: path}
	if c.err != nil || !source.Set {
		return result
	}
	value, err := exprx.CompileValue(source.Raw)
	if err != nil {
		c.err = fmt.Errorf("%s: %w", path, err)
		return result
	}
	result.value = value
	return result
}

func (c *fieldCompiler) entity(path string, source config.EntityMapping) entityMapping {
	return entityMapping{
		typ: c.field(path+".type", source.Type),
		id:  c.field(path+".id", source.ID),
	}
}

func (c *fieldCompiler) named(path string, sources []config.NamedValue) []named {
	fields := make([]named, 0, len(sources))
	for _, source := range sources {
		fields = append(fields, named{name: source.Name, field: c.field(path+"."+source.Name, source.Value)})
	}
	return fields
}

func compileEvent(source *config.EventMapping) (*eventMapping, error) {
	var c fieldCompiler
	mapping := &eventMapping{
		id:     c.field("event.id", source.ID),
		time:   c.field("event.time", source.Time),
		typ:    c.field("event.type", source.Type),
		entity: c.entity("event.entity", source.Entity),
		attrs:  c.named("event.attrs", source.Attrs),
		links:  c.named("event.links", source.Links),
	}
	return mapping, c.err
}

func compileLabel(source *config.LabelMapping) (*labelMapping, error) {
	var c fieldCompiler
	mapping := &labelMapping{
		name:   c.field("label.name", source.Name),
		entity: c.entity("label.entity", source.Entity),
		value:  c.field("label.value", source.Value),
		reason: c.field("label.reason", source.Reason),
		time:   c.field("label.time", source.Time),
	}
	return mapping, c.err
}
