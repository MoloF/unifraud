package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/MoloF/unifraud/internal/event"
)

// document is what the strict parse makes of the text of a file.
type document struct {
	config Config
	// set holds the path of every key the file gives a value to. The
	// defaults fill the keys that are not in it, and the check tells a key
	// set to zero from a key left out. A key written without a value is not
	// set.
	set map[string]bool
	// unread are the durations and windows that do not read. They belong to
	// the check step, which reports all its problems, each by the path to
	// its key; the parse only keeps them.
	unread []Problem
}

// maxAliasedNodes and maxAliasedBytes are how much of a file its aliases may
// repeat: the nodes of what an alias stands for, and the bytes of the text of
// the scalars among them, the keys of mappings too. Both are counted once for
// every alias that leads to them.
//
// An alias costs a few bytes of the file, and what it stands for is read
// again in full. Aliases to blocks that hold aliases multiply the nodes. An
// alias to a long scalar repeats its text at the price of one node: a problem
// quotes the name it turns down, and an expression is compiled, once for every
// alias. Without the limits a file of a few kilobytes takes gigabytes of
// memory and tens of seconds.
//
// The limits hold what the aliases add to a file, not the file. Within them a
// file costs what it would cost with every alias written out, and written out
// it would have at most this many nodes and this many bytes of text more.
// That price is fixed but not small: a hundred thousand items of a list that
// are each turned down take tens to hundreds of megabytes, with aliases or
// without them.
//
// The limit of the nodes leaves room for a block of a hundred keys repeated
// four hundred times. The limit of the text gives each of those nodes twenty
// bytes. The keys and the values of a config are shorter than that on
// average, so a file within the first limit meets the second one only when
// its aliases stand for long text.
const (
	maxAliasedNodes = 100_000
	maxAliasedBytes = 2_000_000
)

// parse is the second step: YAML with a strict check of the fields. An
// unknown field, a repeated key and a value of a wrong type are errors with
// the line of the file. The keys the config knows are the cases of the
// switches below; the list of keys in the spec is their source.
//
// No error quotes a value of the file: after the substitution it may be a
// secret.
func parse(text []byte) (*document, error) {
	doc := &document{set: make(map[string]bool)}
	decoder := yaml.NewDecoder(bytes.NewReader(text))
	var root yaml.Node
	if err := decoder.Decode(&root); err != nil {
		if errors.Is(err, io.EOF) {
			// An empty file is a config where every key has its default.
			return doc, nil
		}
		return nil, yamlError(err)
	}
	var second yaml.Node
	if err := decoder.Decode(&second); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, yamlError(err)
		}
		return nil, &lineError{line: second.Line, reason: "the file holds more than one YAML document"}
	}
	if root.Kind != yaml.DocumentNode || len(root.Content) != 1 {
		return nil, &lineError{line: root.Line, reason: "expected a mapping"}
	}
	if err := checkAliases(&root); err != nil {
		return nil, err
	}
	if err := doc.readConfig(root.Content[0]); err != nil {
		return nil, err
	}
	return doc, nil
}

// parserProblems are the problems the YAML library reports with a line
// counted from 0: it adds one only for the problems of its scanner. The list
// is the one of the version in go.mod.
var parserProblems = []string{
	"did not find expected <stream-start>",
	"did not find expected <document start>",
	"did not find expected node content",
	"did not find expected '-' indicator",
	"did not find expected key",
	"did not find expected ',' or ']'",
	"did not find expected ',' or '}'",
	"found undefined tag handle",
	"found duplicate %YAML directive",
	"found incompatible YAML document",
	"found duplicate %TAG directive",
}

// yamlError takes the line out of a syntax error of the YAML library, which
// carries it in its text only. The line is where the broken block starts
// when the library knows the block, and where the problem is otherwise, so
// the reason says "at or below".
func yamlError(err error) error {
	reason := strings.TrimPrefix(err.Error(), "yaml: ")
	// The library leaves the line out when it is the first one.
	line := 1
	if rest, ok := strings.CutPrefix(reason, "line "); ok {
		if number, text, ok := strings.Cut(rest, ": "); ok {
			if n, convErr := strconv.Atoi(number); convErr == nil {
				line, reason = n, text
				for _, problem := range parserProblems {
					if reason == problem {
						line++
						break
					}
				}
			}
		}
	}
	if strings.HasPrefix(reason, "unknown anchor") {
		// The library quotes the name of the anchor, which is a value of
		// the file that starts with "*".
		reason = "unknown anchor referenced"
	}
	return &lineError{line: line, reason: "invalid YAML at or below this line: " + reason}
}

// checkAliases holds the aliases of a file to maxAliasedNodes and to
// maxAliasedBytes before the file is read. The reading follows an alias
// wherever it meets one; the guard of the YAML library against aliases that
// multiply works only when the library fills Go values itself, and here it
// gives the tree of the file as it is.
func checkAliases(root *yaml.Node) error {
	walk := aliasWalk{inside: make(map[*yaml.Node]bool)}
	return walk.visit(root, 0)
}

// aliasWalk goes over a file the way the reading does, into what every alias
// stands for, and counts what it reaches through an alias: the nodes and the
// bytes of the text of the scalars among them.
type aliasWalk struct {
	// repeated is the number of nodes reached through an alias so far.
	repeated int
	// text is the number of bytes of the scalars reached through an alias so
	// far, the keys of mappings among them.
	text int
	// inside holds the nodes the walk is in after it followed an alias to
	// them.
	inside map[*yaml.Node]bool
}

// visit walks a node and what is under it. aliasLine is the line of the alias
// that led here, the first one on the way from the top of the file, and 0
// when no alias did. The walk stops with an error on that line as soon as a
// count is over its limit, so it never does more work than the limit of the
// nodes and the size of the file allow.
func (w *aliasWalk) visit(node *yaml.Node, aliasLine int) error {
	if aliasLine > 0 {
		w.repeated++
		if w.repeated > maxAliasedNodes {
			return &lineError{line: aliasLine, reason: fmt.Sprintf("the aliases of the file repeat more than %d nodes", maxAliasedNodes)}
		}
		if node.Kind == yaml.ScalarNode {
			w.text += len(node.Value)
			if w.text > maxAliasedBytes {
				return &lineError{line: aliasLine, reason: fmt.Sprintf("the aliases of the file repeat more than %d bytes of text", maxAliasedBytes)}
			}
		}
	}
	if node.Kind != yaml.AliasNode {
		for _, child := range node.Content {
			if err := w.visit(child, aliasLine); err != nil {
				return err
			}
		}
		return nil
	}
	anchored := node.Alias
	if anchored == nil || w.inside[anchored] {
		// An alias to a block the walk is already in: the block holds
		// itself. The walk does not go round; the reading ends such a file
		// with a value of a wrong type, because the keys of the config nest
		// only so deep.
		return nil
	}
	if aliasLine == 0 {
		aliasLine = node.Line
	}
	w.inside[anchored] = true
	err := w.visit(anchored, aliasLine)
	delete(w.inside, anchored)
	return err
}

// pair is one key of a mapping with its value.
type pair struct {
	key   string
	value *yaml.Node
	// path is the path to the key from the top of the file.
	path string
	// line is the line of the key.
	line int
}

// pairs lists the keys of a mapping in the order of the file. A mapping
// without a value is empty.
func pairs(node *yaml.Node, path string) ([]pair, error) {
	node = resolve(node)
	if isNull(node) {
		return nil, nil
	}
	if node.Kind != yaml.MappingNode {
		return nil, wrongType(node, path, "a mapping")
	}
	list := make([]pair, 0, len(node.Content)/2)
	seen := make(map[string]bool, len(node.Content)/2)
	for i := 0; i+1 < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		if key.Kind != yaml.ScalarNode {
			return nil, wrongType(key, path, "a mapping with plain keys")
		}
		keyPath := join(path, key.Value)
		if seen[key.Value] {
			return nil, &lineError{line: key.Line, reason: "repeated key " + keyPath}
		}
		seen[key.Value] = true
		list = append(list, pair{key: key.Value, value: value, path: keyPath, line: key.Line})
	}
	return list, nil
}

// items lists the elements of a list with the path of each. A list without a
// value is empty.
func items(node *yaml.Node, path string) ([]pair, error) {
	node = resolve(node)
	if isNull(node) {
		return nil, nil
	}
	if node.Kind != yaml.SequenceNode {
		return nil, wrongType(node, path, "a list")
	}
	list := make([]pair, 0, len(node.Content))
	for i, item := range node.Content {
		list = append(list, pair{value: item, path: fmt.Sprintf("%s[%d]", path, i), line: item.Line})
	}
	return list, nil
}

// resolve follows an alias to the node it stands for.
func resolve(node *yaml.Node) *yaml.Node {
	if node.Kind == yaml.AliasNode && node.Alias != nil {
		return node.Alias
	}
	return node
}

func isNull(node *yaml.Node) bool {
	node = resolve(node)
	return node.Kind == yaml.ScalarNode && node.ShortTag() == "!!null"
}

func join(path string, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

func unknownField(kv pair) error {
	return &lineError{line: kv.line, reason: "unknown field " + kv.path}
}

func wrongType(node *yaml.Node, path string, expected string) error {
	if path == "" {
		return &lineError{line: node.Line, reason: "expected " + expected}
	}
	return &lineError{line: node.Line, reason: path + ": expected " + expected}
}

// The functions below read one value each. A key without a value is left as
// it is and is not marked as set.

func (d *document) text(node *yaml.Node, path string, out *string) error {
	node = resolve(node)
	if isNull(node) {
		return nil
	}
	if node.Kind != yaml.ScalarNode {
		return wrongType(node, path, "a string")
	}
	// Any scalar is taken as its text: a value that came from the
	// environment may look like a number.
	*out = node.Value
	d.set[path] = true
	return nil
}

func (d *document) integer(node *yaml.Node, path string, out *int) error {
	node = resolve(node)
	if isNull(node) {
		return nil
	}
	// The tag is checked first: the library would cut the fraction of a
	// float to fit it into an integer.
	var value int
	if node.Kind != yaml.ScalarNode || node.ShortTag() != "!!int" || node.Decode(&value) != nil {
		return wrongType(node, path, "an integer")
	}
	*out = value
	d.set[path] = true
	return nil
}

func (d *document) number(node *yaml.Node, path string, out *float64) error {
	node = resolve(node)
	if isNull(node) {
		return nil
	}
	var value float64
	if node.Kind != yaml.ScalarNode || node.Decode(&value) != nil {
		return wrongType(node, path, "a number")
	}
	if !isFinite(value) {
		return wrongType(node, path, "a finite number")
	}
	*out = value
	d.set[path] = true
	return nil
}

// isFinite tells a number from what YAML writes as .nan and .inf. No key of
// the config takes those: a threshold or a default that is not a number
// compares false with everything, and JSON cannot hold it.
func isFinite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func (d *document) boolean(node *yaml.Node, path string, out *bool) error {
	node = resolve(node)
	if isNull(node) {
		return nil
	}
	// The tag is checked first: the library would take the string "yes" for
	// true.
	var value bool
	if node.Kind != yaml.ScalarNode || node.ShortTag() != "!!bool" || node.Decode(&value) != nil {
		return wrongType(node, path, "true or false")
	}
	*out = value
	d.set[path] = true
	return nil
}

func (d *document) texts(node *yaml.Node, path string, out *[]string) error {
	list, err := items(node, path)
	if err != nil {
		return err
	}
	if isNull(node) {
		return nil
	}
	values := make([]string, 0, len(list))
	for _, item := range list {
		value := resolve(item.value)
		if value.Kind != yaml.ScalarNode || isNull(value) {
			return wrongType(value, item.path, "a string")
		}
		values = append(values, value.Value)
	}
	*out = values
	d.set[path] = true
	return nil
}

// duration reads a duration. A scalar that is not a duration is a problem of
// the check step, see document.unread.
func (d *document) duration(node *yaml.Node, path string, out *time.Duration) error {
	node = resolve(node)
	if isNull(node) {
		return nil
	}
	if node.Kind != yaml.ScalarNode {
		return wrongType(node, path, "a duration")
	}
	value, err := ParseDuration(node.Value)
	if err != nil {
		d.unread = append(d.unread, Problem{Key: path, Reason: err.Error()})
		return nil
	}
	*out = value
	d.set[path] = true
	return nil
}

func (d *document) window(node *yaml.Node, path string, out *Window) error {
	node = resolve(node)
	if isNull(node) {
		return nil
	}
	if node.Kind != yaml.ScalarNode {
		return wrongType(node, path, `a duration or "all"`)
	}
	value, err := parseWindow(node.Value)
	if err != nil {
		d.unread = append(d.unread, Problem{Key: path, Reason: err.Error()})
		return nil
	}
	*out = value
	d.set[path] = true
	return nil
}

// value reads a field of a mapping: a scalar that stays as YAML read it.
func (d *document) value(node *yaml.Node, path string, out *Value) error {
	node = resolve(node)
	if isNull(node) {
		return nil
	}
	if node.Kind != yaml.ScalarNode {
		return wrongType(node, path, "a string, a number or a boolean")
	}
	raw := scalar(node)
	if number, ok := raw.(float64); ok && !isFinite(number) {
		return wrongType(node, path, "a finite number")
	}
	*out = Value{Set: true, Raw: raw}
	d.set[path] = true
	return nil
}

// scalar returns a YAML scalar as an int64, a float64, a bool or, for
// everything else, the string of its text.
func scalar(node *yaml.Node) any {
	switch node.ShortTag() {
	case "!!int":
		var value int64
		if node.Decode(&value) == nil {
			return value
		}
	case "!!float":
		var value float64
		if node.Decode(&value) == nil {
			return value
		}
	case "!!bool":
		var value bool
		if node.Decode(&value) == nil {
			return value
		}
	}
	return node.Value
}

func (d *document) namedValues(node *yaml.Node, path string, out *[]NamedValue) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		named := NamedValue{Name: kv.key}
		if err := d.value(kv.value, kv.path, &named.Value); err != nil {
			return err
		}
		*out = append(*out, named)
	}
	return nil
}

// The functions below read one mapping each: a section of the file, an item
// of a list or a block.

func (d *document) readConfig(node *yaml.Node) error {
	list, err := pairs(node, "")
	if err != nil {
		return err
	}
	c := &d.config
	for _, kv := range list {
		switch kv.key {
		case "server":
			err = d.readServer(kv.value, kv.path, &c.Server)
		case "storage":
			err = d.readStorage(kv.value, kv.path, &c.Storage)
		case "engine":
			err = d.readEngine(kv.value, kv.path, &c.Engine)
		case "sources":
			err = d.readSources(kv.value, kv.path, &c.Sources)
		case "routes":
			err = d.readRoutes(kv.value, kv.path, &c.Routes)
		case "pipelines":
			err = d.readPipelines(kv.value, kv.path, &c.Pipelines)
		case "outputs":
			err = d.readOutputs(kv.value, kv.path, &c.Outputs)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readServer(node *yaml.Node, path string, out *Server) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "listen":
			err = d.text(kv.value, kv.path, &out.Listen)
		case "admin_token":
			err = d.text(kv.value, kv.path, &out.AdminToken)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readStorage(node *yaml.Node, path string, out *Storage) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "path":
			err = d.text(kv.value, kv.path, &out.Path)
		case "in_memory":
			err = d.boolean(kv.value, kv.path, &out.InMemory)
		case "fsync":
			err = d.boolean(kv.value, kv.path, &out.Fsync)
		case "decision_ttl":
			err = d.duration(kv.value, kv.path, &out.DecisionTTL)
		case "dlq_ttl":
			err = d.duration(kv.value, kv.path, &out.DLQTTL)
		case "memtable_mb":
			err = d.integer(kv.value, kv.path, &out.MemtableMB)
		case "block_cache_mb":
			err = d.integer(kv.value, kv.path, &out.BlockCacheMB)
		case "gc_every":
			err = d.duration(kv.value, kv.path, &out.GCEvery)
		case "cache_entities":
			err = d.integer(kv.value, kv.path, &out.CacheEntities)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readEngine(node *yaml.Node, path string, out *Engine) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "workers":
			err = d.integer(kv.value, kv.path, &out.Workers)
		case "max_batch":
			err = d.integer(kv.value, kv.path, &out.MaxBatch)
		case "linger":
			err = d.duration(kv.value, kv.path, &out.Linger)
		case "watchdog":
			err = d.duration(kv.value, kv.path, &out.Watchdog)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readSources(node *yaml.Node, path string, out *[]Source) error {
	list, err := items(node, path)
	if err != nil {
		return err
	}
	for _, item := range list {
		var source Source
		if err := d.readSource(item.value, item.path, &source); err != nil {
			return err
		}
		*out = append(*out, source)
	}
	return nil
}

func (d *document) readSource(node *yaml.Node, path string, out *Source) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "name":
			err = d.text(kv.value, kv.path, &out.Name)
		case "type":
			err = d.text(kv.value, kv.path, &out.Type)
		case "brokers":
			err = d.texts(kv.value, kv.path, &out.Brokers)
		case "group":
			err = d.text(kv.value, kv.path, &out.Group)
		case "topics":
			err = d.texts(kv.value, kv.path, &out.Topics)
		case "start":
			err = d.text(kv.value, kv.path, &out.Start)
		case "dlq_topic":
			err = d.text(kv.value, kv.path, &out.DLQTopic)
		case "sasl":
			err = d.readSASL(kv.value, kv.path, &out.SASL)
		case "tls":
			err = d.readTLS(kv.value, kv.path, &out.TLS)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readSASL(node *yaml.Node, path string, out **SASL) error {
	if isNull(node) {
		return nil
	}
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	sasl := &SASL{}
	for _, kv := range list {
		switch kv.key {
		case "mechanism":
			err = d.text(kv.value, kv.path, &sasl.Mechanism)
		case "username":
			err = d.text(kv.value, kv.path, &sasl.Username)
		case "password":
			err = d.text(kv.value, kv.path, &sasl.Password)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	*out = sasl
	return nil
}

func (d *document) readTLS(node *yaml.Node, path string, out **TLS) error {
	if isNull(node) {
		return nil
	}
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	tls := &TLS{}
	for _, kv := range list {
		switch kv.key {
		case "enabled":
			err = d.boolean(kv.value, kv.path, &tls.Enabled)
		case "ca_file":
			err = d.text(kv.value, kv.path, &tls.CAFile)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	*out = tls
	return nil
}

func (d *document) readRoutes(node *yaml.Node, path string, out *[]Route) error {
	list, err := items(node, path)
	if err != nil {
		return err
	}
	for _, item := range list {
		var route Route
		if err := d.readRoute(item.value, item.path, &route); err != nil {
			return err
		}
		*out = append(*out, route)
	}
	return nil
}

func (d *document) readRoute(node *yaml.Node, path string, out *Route) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "name":
			err = d.text(kv.value, kv.path, &out.Name)
		case "source":
			err = d.text(kv.value, kv.path, &out.Source)
		case "topics":
			err = d.texts(kv.value, kv.path, &out.Topics)
		case "when":
			err = d.text(kv.value, kv.path, &out.When)
		case "foreach":
			err = d.text(kv.value, kv.path, &out.Foreach)
		case "event":
			err = d.readEventMapping(kv.value, kv.path, &out.Event)
		case "label":
			err = d.readLabelMapping(kv.value, kv.path, &out.Label)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readEventMapping(node *yaml.Node, path string, out **EventMapping) error {
	if isNull(node) {
		return nil
	}
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	mapping := &EventMapping{}
	for _, kv := range list {
		switch kv.key {
		case "id":
			err = d.value(kv.value, kv.path, &mapping.ID)
		case "time":
			err = d.value(kv.value, kv.path, &mapping.Time)
		case "type":
			err = d.value(kv.value, kv.path, &mapping.Type)
		case "entity":
			err = d.readEntityMapping(kv.value, kv.path, &mapping.Entity)
		case "attrs":
			err = d.namedValues(kv.value, kv.path, &mapping.Attrs)
		case "links":
			err = d.namedValues(kv.value, kv.path, &mapping.Links)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	*out = mapping
	return nil
}

func (d *document) readLabelMapping(node *yaml.Node, path string, out **LabelMapping) error {
	if isNull(node) {
		return nil
	}
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	mapping := &LabelMapping{}
	for _, kv := range list {
		switch kv.key {
		case "name":
			err = d.value(kv.value, kv.path, &mapping.Name)
		case "entity":
			err = d.readEntityMapping(kv.value, kv.path, &mapping.Entity)
		case "value":
			err = d.value(kv.value, kv.path, &mapping.Value)
		case "reason":
			err = d.value(kv.value, kv.path, &mapping.Reason)
		case "time":
			err = d.value(kv.value, kv.path, &mapping.Time)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	*out = mapping
	return nil
}

func (d *document) readEntityMapping(node *yaml.Node, path string, out *EntityMapping) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "type":
			err = d.value(kv.value, kv.path, &out.Type)
		case "id":
			err = d.value(kv.value, kv.path, &out.ID)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readPipelines(node *yaml.Node, path string, out *[]Pipeline) error {
	list, err := items(node, path)
	if err != nil {
		return err
	}
	for _, item := range list {
		var pipeline Pipeline
		if err := d.readPipeline(item.value, item.path, &pipeline); err != nil {
			return err
		}
		*out = append(*out, pipeline)
	}
	return nil
}

func (d *document) readPipeline(node *yaml.Node, path string, out *Pipeline) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "name":
			err = d.text(kv.value, kv.path, &out.Name)
		case "entity_type":
			err = d.text(kv.value, kv.path, &out.EntityType)
		case "key":
			err = d.text(kv.value, kv.path, &out.Key)
		case "on":
			err = d.texts(kv.value, kv.path, &out.On)
		case "when":
			err = d.text(kv.value, kv.path, &out.When)
		case "score_on":
			err = d.texts(kv.value, kv.path, &out.ScoreOn)
		case "features":
			err = d.readFeatures(kv.value, kv.path, &out.Features)
		case "history":
			err = d.integer(kv.value, kv.path, &out.History)
		case "dedup":
			err = d.integer(kv.value, kv.path, &out.Dedup)
		case "rules":
			err = d.readRules(kv.value, kv.path, &out.Rules)
		case "model":
			err = d.readModel(kv.value, kv.path, &out.Model)
		case "label":
			err = d.text(kv.value, kv.path, &out.Label)
		case "policy":
			err = d.readPolicy(kv.value, kv.path, &out.Policy)
		case "emit":
			err = d.text(kv.value, kv.path, &out.Emit)
		case "sweep":
			err = d.readSweep(kv.value, kv.path, &out.Sweep)
		case "suggestions":
			err = d.readSuggestions(kv.value, kv.path, &out.Suggestions)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readFeatures(node *yaml.Node, path string, out *[]Feature) error {
	list, err := items(node, path)
	if err != nil {
		return err
	}
	for _, item := range list {
		var feature Feature
		if err := d.readFeature(item.value, item.path, &feature); err != nil {
			return err
		}
		*out = append(*out, feature)
	}
	return nil
}

func (d *document) readFeature(node *yaml.Node, path string, out *Feature) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "name":
			err = d.text(kv.value, kv.path, &out.Name)
		case "agg":
			err = d.text(kv.value, kv.path, &out.Agg)
		case "expr":
			err = d.text(kv.value, kv.path, &out.Expr)
		case "value":
			err = d.text(kv.value, kv.path, &out.Value)
		case "on":
			err = d.texts(kv.value, kv.path, &out.On)
		case "when":
			err = d.text(kv.value, kv.path, &out.When)
		case "default":
			err = d.number(kv.value, kv.path, &out.Default)
		case "transform":
			err = d.text(kv.value, kv.path, &out.Transform)
		case "window":
			err = d.window(kv.value, kv.path, &out.Window)
		case "buckets":
			err = d.integer(kv.value, kv.path, &out.Buckets)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readRules(node *yaml.Node, path string, out *[]Rule) error {
	list, err := items(node, path)
	if err != nil {
		return err
	}
	for _, item := range list {
		var rule Rule
		if err := d.readRule(item.value, item.path, &rule); err != nil {
			return err
		}
		*out = append(*out, rule)
	}
	return nil
}

func (d *document) readRule(node *yaml.Node, path string, out *Rule) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "name":
			err = d.text(kv.value, kv.path, &out.Name)
		case "when":
			err = d.text(kv.value, kv.path, &out.When)
		case "level":
			var level string
			err = d.text(kv.value, kv.path, &level)
			out.Level = event.Level(level)
		case "score":
			var score float64
			err = d.number(kv.value, kv.path, &score)
			if err == nil && d.set[kv.path] {
				out.Score = &score
			}
		case "action":
			err = d.text(kv.value, kv.path, &out.Action)
		case "reason":
			err = d.text(kv.value, kv.path, &out.Reason)
		case "disabled":
			err = d.boolean(kv.value, kv.path, &out.Disabled)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readModel(node *yaml.Node, path string, out *Model) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "algo":
			err = d.text(kv.value, kv.path, &out.Algo)
		case "auto_promote_first":
			err = d.boolean(kv.value, kv.path, &out.AutoPromoteFirst)
		case "max_challengers":
			err = d.integer(kv.value, kv.path, &out.MaxChallengers)
		case "max_archived":
			err = d.integer(kv.value, kv.path, &out.MaxArchived)
		case "remote":
			err = d.readRemote(kv.value, kv.path, &out.Remote)
		case "train":
			err = d.readTrain(kv.value, kv.path, &out.Train)
		case "iforest":
			err = d.readIForest(kv.value, kv.path, &out.IForest)
		case "gbdt":
			err = d.readGBDT(kv.value, kv.path, &out.GBDT)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readRemote(node *yaml.Node, path string, out *Remote) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "timeout":
			err = d.duration(kv.value, kv.path, &out.Timeout)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readTrain(node *yaml.Node, path string, out *Train) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "every":
			err = d.duration(kv.value, kv.path, &out.Every)
		case "min_samples":
			err = d.integer(kv.value, kv.path, &out.MinSamples)
		case "min_positives":
			err = d.integer(kv.value, kv.path, &out.MinPositives)
		case "holdout":
			err = d.number(kv.value, kv.path, &out.Holdout)
		case "top_k":
			err = d.integer(kv.value, kv.path, &out.TopK)
		case "seed":
			err = d.integer(kv.value, kv.path, &out.Seed)
		case "reservoir":
			err = d.integer(kv.value, kv.path, &out.Reservoir)
		case "max_labeled":
			err = d.integer(kv.value, kv.path, &out.MaxLabeled)
		case "calibration_points":
			err = d.integer(kv.value, kv.path, &out.CalibrationPoints)
		case "selfcheck_vectors":
			err = d.integer(kv.value, kv.path, &out.SelfcheckVectors)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readIForest(node *yaml.Node, path string, out *IForest) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "trees":
			err = d.integer(kv.value, kv.path, &out.Trees)
		case "sample":
			err = d.integer(kv.value, kv.path, &out.Sample)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readGBDT(node *yaml.Node, path string, out *GBDT) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "trees":
			err = d.integer(kv.value, kv.path, &out.Trees)
		case "depth":
			err = d.integer(kv.value, kv.path, &out.Depth)
		case "learning_rate":
			err = d.number(kv.value, kv.path, &out.LearningRate)
		case "min_leaf":
			err = d.integer(kv.value, kv.path, &out.MinLeaf)
		case "lambda":
			err = d.number(kv.value, kv.path, &out.Lambda)
		case "subsample":
			err = d.number(kv.value, kv.path, &out.Subsample)
		case "colsample":
			err = d.number(kv.value, kv.path, &out.Colsample)
		case "bins":
			err = d.integer(kv.value, kv.path, &out.Bins)
		case "max_pos_weight":
			err = d.number(kv.value, kv.path, &out.MaxPosWeight)
		case "early_stop":
			err = d.integer(kv.value, kv.path, &out.EarlyStop)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readPolicy(node *yaml.Node, path string, out *Policy) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "mode":
			var mode string
			err = d.text(kv.value, kv.path, &mode)
			out.Mode = event.Mode(mode)
		case "flag_at":
			err = d.number(kv.value, kv.path, &out.FlagAt)
		case "act_at":
			err = d.number(kv.value, kv.path, &out.ActAt)
		case "action":
			err = d.text(kv.value, kv.path, &out.Action)
		case "case_cooldown":
			err = d.duration(kv.value, kv.path, &out.CaseCooldown)
		case "max_open_cases":
			err = d.integer(kv.value, kv.path, &out.MaxOpenCases)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readSweep(node *yaml.Node, path string, out *Sweep) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "every":
			err = d.duration(kv.value, kv.path, &out.Every)
		case "idle_for":
			err = d.duration(kv.value, kv.path, &out.IdleFor)
		case "batch":
			err = d.integer(kv.value, kv.path, &out.Batch)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readSuggestions(node *yaml.Node, path string, out *Suggestions) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "min_precision":
			err = d.number(kv.value, kv.path, &out.MinPrecision)
		case "min_support":
			err = d.integer(kv.value, kv.path, &out.MinSupport)
		case "max_open":
			err = d.integer(kv.value, kv.path, &out.MaxOpen)
		case "overload_window":
			err = d.duration(kv.value, kv.path, &out.OverloadWindow)
		case "overload_ratio":
			err = d.number(kv.value, kv.path, &out.OverloadRatio)
		case "overload_min_open":
			err = d.integer(kv.value, kv.path, &out.OverloadMinOpen)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readOutputs(node *yaml.Node, path string, out *[]Output) error {
	list, err := items(node, path)
	if err != nil {
		return err
	}
	for _, item := range list {
		var output Output
		if err := d.readOutput(item.value, item.path, &output); err != nil {
			return err
		}
		*out = append(*out, output)
	}
	return nil
}

func (d *document) readOutput(node *yaml.Node, path string, out *Output) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "name":
			err = d.text(kv.value, kv.path, &out.Name)
		case "type":
			err = d.text(kv.value, kv.path, &out.Type)
		case "timeout":
			err = d.duration(kv.value, kv.path, &out.Timeout)
		case "brokers":
			err = d.texts(kv.value, kv.path, &out.Brokers)
		case "topic":
			err = d.text(kv.value, kv.path, &out.Topic)
		case "sasl":
			err = d.readSASL(kv.value, kv.path, &out.SASL)
		case "tls":
			err = d.readTLS(kv.value, kv.path, &out.TLS)
		case "url":
			err = d.text(kv.value, kv.path, &out.URL)
		case "secret":
			err = d.text(kv.value, kv.path, &out.Secret)
		case "path":
			err = d.text(kv.value, kv.path, &out.Path)
		case "kinds":
			err = d.texts(kv.value, kv.path, &out.Kinds)
		case "pipelines":
			err = d.texts(kv.value, kv.path, &out.Pipelines)
		case "batch":
			err = d.integer(kv.value, kv.path, &out.Batch)
		case "retry":
			err = d.readRetry(kv.value, kv.path, &out.Retry)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (d *document) readRetry(node *yaml.Node, path string, out *Retry) error {
	list, err := pairs(node, path)
	if err != nil {
		return err
	}
	for _, kv := range list {
		switch kv.key {
		case "min":
			err = d.duration(kv.value, kv.path, &out.Min)
		case "max":
			err = d.duration(kv.value, kv.path, &out.Max)
		case "jitter":
			err = d.number(kv.value, kv.path, &out.Jitter)
		default:
			err = unknownField(kv)
		}
		if err != nil {
			return err
		}
	}
	return nil
}
