package main

import (
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/MoloF/unifraud/internal/config"
)

const (
	soundSource = "sources:\n  - {name: main, type: kafka, brokers: [b:9092], topics: [orders.created]}\n"
	soundEvent  = "event: {type: orders.created, entity: {type: user, id: =body.user_id}}"
	soundLabel  = "label: {name: marked, entity: {type: user, id: =body.user_id}, value: 1}"
)

// checkRejected runs validate on a config with one mistake and wants the code
// 2 and one line of stderr: the path to the key and the parts of the reason.
func checkRejected(t *testing.T, text string, key string, parts ...string) {
	t.Helper()
	path := writeConfig(t, text)
	code, stdout, stderr := execute([]string{"validate", "-c", path}, noEnv)
	if code != 2 || stdout != "" {
		t.Fatalf("exit code = %d, stdout = %q; want 2 and an empty stdout\nstderr: %s\n%s", code, stdout, clip(stderr), clip(text))
	}
	if want := path + ": " + key + ": "; !strings.HasPrefix(stderr, want) || strings.Count(stderr, "\n") != 1 {
		t.Errorf("stderr = %q, want one line that starts with %q", clip(stderr), want)
	}
	for _, part := range parts {
		if !strings.Contains(stderr, part) {
			t.Errorf("stderr = %q, want it to contain %q", clip(stderr), part)
		}
	}
}

// Every mistake in a route stops validate with the path to its key.
func TestRunValidate_routes(t *testing.T) {
	// good is a sound route before the one with the mistake.
	const good = "routes:\n  - {name: users, topics: [users.marked], " + soundLabel + "}\n"
	route := func(keys string) string { return good + "  - {name: orders, " + keys + "}\n" }
	event := func(keys string) string { return route("topics: [orders.created], event: {" + keys + "}") }
	label := func(keys string) string { return route("topics: [orders.created], label: {" + keys + "}") }
	const (
		at     = "routes[1]."
		user   = "entity: {type: user, id: =body.user_id}"
		noUser = "name: marked, value: 1"
	)
	long := strings.Repeat("x", 256)
	cases := []struct {
		name   string
		text   string
		key    string
		reason string
	}{
		{"name off the pattern", good + "  - {name: Orders, topics: [a], " + soundEvent + "}\n", at + "name", "does not match"},
		{"no name", good + "  - {topics: [a], " + soundEvent + "}\n", at + "name", "is required"},
		{"repeated name", good + "  - {name: users, topics: [a], " + soundEvent + "}\n", at + "name", "routes[0]"},
		{"no topics", route(soundEvent), at + "topics", "is required"},
		{"empty topics", route("topics: [], " + soundEvent), at + "topics", "is required"},
		{"empty string in topics", route("topics: [orders.created, ''], " + soundEvent), at + "topics[1]", "is empty"},
		{"source that is not in sources", soundSource + route("topics: [a], source: other, "+soundEvent), at + "source", `"other"`},
		{"neither event nor label", route("topics: [a]"), at + "event", "is required"},

		// The fields every event and every label has.
		{"event without a type", event(user), at + "event.type", "is required"},
		{"event without entity.type", event("type: a, entity: {id: =body.id}"), at + "event.entity.type", "is required"},
		{"event without entity.id", event("type: a, entity: {type: user}"), at + "event.entity.id", "is required"},
		{"label without a name", label("value: 1, " + user), at + "label.name", "is required"},
		{"label without entity.type", label(noUser + ", entity: {id: =body.id}"), at + "label.entity.type", "is required"},
		{"label without entity.id", label(noUser + ", entity: {type: user}"), at + "label.entity.id", "is required"},
		{"label without a value", label("name: marked, " + user), at + "label.value", "is required"},

		// Literals that do not fit their fields.
		{"empty type", event("type: '', " + user), at + "event.type", "is required"},
		{"type that is a number", event("type: 5, " + user), at + "event.type", "expected a string"},
		{"empty entity.type", event("type: a, entity: {type: '', id: =body.id}"), at + "event.entity.type", "is required"},
		{"entity.type that is a boolean", event("type: a, entity: {type: true, id: =body.id}"), at + "event.entity.type", "expected a string"},
		{"entity.type over the limit", event("type: a, entity: {type: " + long + ", id: =body.id}"), at + "event.entity.type", "the limit is 255"},
		{"empty entity.id", event("type: a, entity: {type: user, id: ''}"), at + "event.entity.id", "is required"},
		{"entity.id that is a boolean", event("type: a, entity: {type: user, id: true}"), at + "event.entity.id", "expected a string or a number"},
		{"entity.id over the limit", event("type: a, entity: {type: user, id: " + strings.Repeat("x", 64_001) + "}"), at + "event.entity.id", "the limit is 64000"},
		{"id that is a boolean", event("type: a, id: true, " + user), at + "event.id", "expected a string or a number"},
		{"time that is not one", event("type: a, time: yesterday, " + user), at + "event.time", "time"},
		{"link that is a boolean", event("type: a, links: {device: false}, " + user), at + "event.links.device", "expected a string or a number"},
		{"link over the limit", event("type: a, links: {device: " + strings.Repeat("x", 64_001) + "}, " + user), at + "event.links.device", "the limit is 64000"},
		{"empty name of a label", label("name: '', value: 1, " + user), at + "label.name", "is required"},
		{"name of a label over the limit", label("name: " + long + ", value: 1, " + user), at + "label.name", "the limit is 255"},
		{"value 2", label("name: marked, value: 2, " + user), at + "label.value", "1 or 0"},
		{"value that is a boolean", label("name: marked, value: true, " + user), at + "label.value", "1 or 0"},
		{"value that is a string", label("name: marked, value: '1', " + user), at + "label.value", "1 or 0"},
		{"reason that is a number", label("reason: 7, " + noUser + ", " + user), at + "label.reason", "expected a string"},
		{"time of a label that is not one", label("time: true, " + noUser + ", " + user), at + "label.time", "time"},

		// Expressions.
		{"when does not compile", route("topics: [a], when: body.kind ==, " + soundEvent), at + "when", ""},
		{"foreach does not compile", route("topics: [a], foreach: f.items, " + soundEvent), at + "foreach", "unknown name f"},
		{"field of an event does not compile", event("type: =now(), " + user), at + "event.type", "unknown name now"},
		{"attribute does not compile", event("type: a, attrs: {amount: =num(}, " + user), at + "event.attrs.amount", ""},
		{"field of a label does not compile", label("reason: =keys(body), " + noUser + ", " + user), at + "label.reason", "unknown name keys"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { checkRejected(t, tc.text, tc.key, tc.reason) })
	}
}

// Every mistake in a source stops validate with the path to its key. The
// blocks sasl and tls of an output of Kafka go by the same rules.
func TestRunValidate_sources(t *testing.T) {
	source := func(keys string) string { return "sources:\n  - {" + keys + "}\n" }
	brokers := func(list string) string {
		return source("name: main, type: kafka, topics: [a], brokers: [" + list + "]")
	}
	const (
		at    = "sources[0]."
		sound = "name: main, type: kafka, brokers: [b:9092], "
		sasl  = sound + "topics: [a], "
		route = "routes:\n  - {name: orders, topics: ['orders.*'], " + soundEvent + "}\n"
	)
	type rejected struct {
		name   string
		text   string
		key    string
		reason string
	}
	cases := []rejected{
		{"name off the pattern", source("name: Main, type: kafka, brokers: [b:9092], topics: [a]"), at + "name", "does not match"},
		{"repeated name", soundSource + "  - {" + sound + "topics: [a]}\n", "sources[1].name", "sources[0]"},
		{"name of the HTTP intake", source("name: http, type: kafka, brokers: [b:9092], topics: [a]"), at + "name", "HTTP"},
		{"no type", source("name: main, brokers: [b:9092], topics: [a]"), at + "type", "is required"},
		{"another type", source("name: main, type: nats, brokers: [b:9092], topics: [a]"), at + "type", "kafka"},
		{"no brokers", source("name: main, type: kafka, topics: [a]"), at + "brokers", "is required"},
		{"empty brokers", source("name: main, type: kafka, brokers: [], topics: [a]"), at + "brokers", "is required"},
		{"empty string in brokers", source("name: main, type: kafka, brokers: [''], topics: [a]"), at + "brokers[0]", "is empty"},
		{"port that is not a number", brokers("b:9092, 'b:x'"), at + "brokers[1]", "port"},
		{"port that is empty", brokers("'b:'"), at + "brokers[0]", "port"},
		{"port from an empty variable", brokers("'b:${PORT:-}'"), at + "brokers[0]", "port"},
		{"port of zero", brokers("'b:0'"), at + "brokers[0]", "port"},
		{"negative port", brokers("'b:-1'"), at + "brokers[0]", "port"},
		{"port over the largest", brokers("'b:65536'"), at + "brokers[0]", "port"},
		{"port over any number", brokers("'b:99999999999999999999'"), at + "brokers[0]", "port"},
		{"several colons that are not IPv6", brokers("'b:9092:9093'"), at + "brokers[0]", "port"},
		{"two addresses in one item", brokers("a, 'b:9092,c:9092'"), at + "brokers[1]", "one address per item"},
		{"two addresses without ports in one item", brokers("'b,c'"), at + "brokers[0]", "one address per item"},
		{"two addresses from a variable", brokers("'${BROKERS:-b,[::1]:9092}'"), at + "brokers[0]", "one address per item"},
		{"IPv6 with a port that is not a number", brokers("'[::1]:x'"), at + "brokers[0]", "port"},
		{"IPv6 with an empty port", brokers("'[::1]:'"), at + "brokers[0]", "port"},
		{"IPv6 with a port without a colon", brokers("'[::1]9092'"), at + "brokers[0]", "port"},
		{"IPv6 without the closing bracket", brokers("'[::1:9092'"), at + "brokers[0]", "bracket"},
		{"empty group", source(sound + "topics: [a], group: ''"), at + "group", "is empty"},
		{"group from an empty variable", source(sound + "topics: [a], group: '${GROUP:-}'"), at + "group", "is empty"},
		{"empty string in topics", source(sound + "topics: [a, '']"), at + "topics[1]", "is empty"},
		{"another start", source(sound + "topics: [a], start: newest"), at + "start", "earliest, latest"},

		{"no topics and no routes", source(sound), at + "topics", "nothing to read"},
		{"empty topics and no routes", source(sound + "topics: []"), at + "topics", "nothing to read"},
		{"no topics and a route of the HTTP intake only", source(sound) + "routes:\n  - {name: orders, source: http, topics: [a], " + soundEvent + "}\n", at + "topics", "nothing to read"},

		{"dlq_topic among the topics", source(sound + "topics: [a, b], dlq_topic: b"), at + "dlq_topic", `"b"`},
		{"dlq_topic under a glob of the topics", source(sound + "topics: [a, 'orders.*'], dlq_topic: orders.dlq"), at + "dlq_topic", `"orders.*"`},
		{"dlq_topic under a topic of a route", source(sound+"dlq_topic: orders.dlq") + route, at + "dlq_topic", `"orders.*"`},
	}
	for _, block := range []struct{ of, at, head string }{
		{"source", at, "sources:\n  - {" + sasl},
		{"output", "outputs[0].", "outputs:\n  - {name: results, type: kafka, brokers: [b:9092], topic: results, "},
	} {
		for _, tc := range []rejected{
			{"sasl without a mechanism", "sasl: {username: u, password: p}", "sasl.mechanism", "is required"},
			{"sasl with an empty mechanism", "sasl: {mechanism: '', username: u, password: p}", "sasl.mechanism", "is required"},
			{"sasl with another mechanism", "sasl: {mechanism: gssapi, username: u, password: p}", "sasl.mechanism", "plain, scram-sha-256, scram-sha-512"},
			{"sasl without a username", "sasl: {mechanism: plain, password: p}", "sasl.username", "is required"},
			{"sasl with an empty username", "sasl: {mechanism: plain, username: '', password: p}", "sasl.username", "is required"},
			{"sasl without a password", "sasl: {mechanism: plain, username: u}", "sasl.password", "is required"},
			{"sasl with an empty password", "sasl: {mechanism: plain, username: u, password: ''}", "sasl.password", "is required"},
		} {
			cases = append(cases, rejected{tc.name + " of the " + block.of, block.head + tc.text + "}\n", block.at + tc.key, tc.reason})
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { checkRejected(t, tc.text, tc.key, tc.reason) })
	}
}

// The address of a broker may come from a variable of the environment: the
// one line of its problem holds nothing of it.
func TestRunValidate_addressOfBrokerIsNotQuoted(t *testing.T) {
	for _, address := range []string{"xx-host:zz", "xx-host:9092,xx-other:9092", "xx-host,xx-other", "[fe80::zz]:zz", "[fe80::zz"} {
		path := writeConfig(t, "sources:\n  - {name: main, type: kafka, topics: [a], brokers: ['${BROKER}']}\n")
		code, _, stderr := execute([]string{"validate", "-c", path}, func(name string) (string, bool) {
			return address, name == "BROKER"
		})
		if want := path + ": sources[0].brokers[0]: "; code != 2 || !strings.HasPrefix(stderr, want) || strings.Count(stderr, "\n") != 1 {
			t.Fatalf("%s: exit code = %d, stderr = %q; want 2 and one line that starts with %q", address, code, stderr, want)
		}
		reason := strings.TrimPrefix(stderr, path)
		for _, piece := range []string{"xx", "zz", "fe80"} {
			if strings.Contains(reason, piece) {
				t.Errorf("%s: the reason %q holds %q of the address", address, reason, piece)
			}
		}
	}
}

// What is close to the mistakes above and is not one.
func TestRunValidate_sourcesAndRoutesAccepted(t *testing.T) {
	const head = "sources:\n  - {name: main, type: kafka, brokers: [b:9092], "
	const route = "routes:\n  - {name: orders, topics: ['orders.*'], " + soundEvent + "}\n"
	cases := []struct {
		name string
		text string
	}{
		{"route of the HTTP intake", "routes:\n  - {name: orders, source: http, topics: [a], " + soundEvent + "}\n"},
		{"route of a source below", route[:len(route)-2] + ", source: main}\n" + soundSource},
		{"event and label in one route", "routes:\n  - {name: orders, topics: [a], " + soundEvent + ", " + soundLabel + "}\n"},
		{"topics of the routes", head + "start: latest}\n" + route},
		{"every form of an address", "sources:\n  - {name: main, type: kafka, topics: [a], brokers: [b, 'b:1', 'b:65535', 'broker-1.example:9092', 127.0.0.1, '127.0.0.1:9092', '::1', '2001:db8::1', 'fe80::1%en0', '[::1]', '[::1]:9092', '[2001:db8::1]:9092']}\n"},
		{"group of its own and one from a variable", head + "topics: [a], group: orders}\n  - {name: second, type: kafka, brokers: [b:9092], topics: [a], group: '${GROUP:-orders}'}\n"},
		{"dlq_topic beside the topics", head + "topics: [orders.created, 'users.*'], dlq_topic: orders.created.dlq}\n"},
		{"dlq_topic under a topic of a route the source does not read", head + "topics: [users], dlq_topic: orders.dlq}\n" + route},
		{"numbers where an ID stands", "routes:\n  - {name: orders, topics: [a], event: {id: 7, time: 1772529300, type: a, entity: {type: user, id: 1042}, links: {device: 5}, attrs: {on: true, n: 1.5, empty: ''}}}\n"},
		{"empty values of the fields that may have none", "routes:\n  - {name: orders, topics: [a], event: {id: '', time: '', type: a, entity: {type: user, id: 1}, links: {device: ''}}}\n"},
		{"label of 0", "routes:\n  - {name: orders, topics: [a], label: {name: marked, entity: {type: user, id: 1}, value: 0, reason: ''}}\n"},
		{"every mechanism and a tls block", head + "topics: [a], sasl: {mechanism: plain, username: u, password: p}, tls: {}}\n" +
			"  - {name: second, type: kafka, brokers: [b:9092], topics: [a], sasl: {mechanism: scram-sha-256, username: u, password: p}, tls: {enabled: false}}\n" +
			"  - {name: third, type: kafka, brokers: [b:9092], topics: [a], sasl: {mechanism: scram-sha-512, username: u, password: p}, tls: {ca_file: /nowhere/ca.pem}}\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeConfig(t, tc.text+"pipelines:\n  - {name: user-orders, entity_type: user}\n")
			code, stdout, stderr := execute([]string{"validate", "-c", path}, noEnv)
			if code != 0 || stdout != path+": ok\n" || stderr != "" {
				t.Errorf("exit code = %d, stdout = %q, stderr = %q; want 0 and ok", code, stdout, stderr)
			}
		})
	}
}

// The keys the intake cannot work with, and the names that go into the keys
// of the storage.
func TestRunValidate_limitsOfIntake(t *testing.T) {
	pipeline := func(keys string) string { return "pipelines:\n  - {name: user-orders, " + keys + "}\n" }
	name := func(length int) string { return strings.Repeat("x", length) }
	cases := []struct {
		name string
		text string
		// key is empty for a config that is accepted.
		key     string
		reasons []string
	}{
		{"max_batch of zero", "engine: {max_batch: 0}\n", "engine.max_batch", []string{"out of range"}},
		{"negative max_batch", "engine: {max_batch: -1}\n", "engine.max_batch", []string{"out of range"}},
		{"smallest max_batch", "engine: {max_batch: 1, linger: 0}\n", "", nil},
		{"dlq_ttl of zero", "storage: {dlq_ttl: 0}\n", "storage.dlq_ttl", []string{"out of range"}},
		{"dlq_ttl below a minute", "storage: {dlq_ttl: 59s}\n", "storage.dlq_ttl", []string{"out of range"}},
		{"dlq_ttl without a unit is one problem", "storage: {dlq_ttl: 5}\n", "storage.dlq_ttl", []string{"without a unit"}},
		{"smallest dlq_ttl", "storage: {dlq_ttl: 1m}\n", "", nil},

		{"name of a link at the limit", pipeline("key: links." + name(255)), "", nil},
		{"name of a link over the limit", pipeline("key: links." + name(256)), "pipelines[0].key", []string{"256", "255"}},
		{"name of a link over the limit in a key only", pipeline("key: links." + strings.Repeat("/", 86)), "pipelines[0].key", []string{"258", "255"}},
		{"label at the limit", pipeline("entity_type: user, label: " + name(255)), "", nil},
		{"label over the limit", pipeline("entity_type: user, label: " + name(256)), "pipelines[0].label", []string{"256", "255"}},
		{"label over the limit in a key only", pipeline("entity_type: user, label: '" + strings.Repeat("%", 86) + "'"), "pipelines[0].label", []string{"258", "255"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.key != "" {
				checkRejected(t, tc.text, tc.key, tc.reasons...)
				return
			}
			path := writeConfig(t, tc.text)
			if code, _, stderr := execute([]string{"validate", "-c", path}, noEnv); code != 0 {
				t.Errorf("exit code = %d, want 0\nstderr: %s", code, stderr)
			}
		})
	}
}

// A value of a variable that could change what the file says is turned down
// by the substitution, wherever the reference stands. The one line of the
// problem names the variable and the line of the reference and holds nothing
// of the value.
func TestRunValidate_valueThatBreaksYAML(t *testing.T) {
	values := []struct {
		name  string
		value string
	}{
		{"line break", "xx-first\nxx-second"},
		{"line break at the end", "xx-token\n"},
		{"line break of Windows", "xx-first\r\nxx-second"},
		{"carriage return", "xx-first\rxx-second"},
		{"next line", "xx-first\u0085xx-second"},
		{"line separator", "xx-first\u2028xx-second"},
		{"paragraph separator", "xx-first\u2029xx-second"},
		{"section of its own after a carriage return", "xx-first\rengine:\r  workers: 7\r#"},
		{"double quote", `xx"zz`},
		{"single quote", "xx'zz"},
		{"backslash", `xx\zz`},
		{"double quote and a comment", `ab" #cd`},
		{"backslash, double quote and a comment", `ab\" #cd`},
		{"section of its own", "x\"\nstorage:\n  path: /xx-elsewhere\n#"},
		{"section of its own after a backslash", "x\\\"\nstorage:\n  path: /xx-elsewhere\n#"},
	}
	places := []struct {
		name string
		text string
		line int
	}{
		{"single quotes", "server:\n  admin_token: '${TOKEN}'\n", 2},
		{"double quotes", "server:\n  listen: \":8080\"\n  admin_token: \"${TOKEN}\"\n", 3},
		{"no quotes", "server:\n  admin_token: ${TOKEN}\n", 2},
		{"comment", "server: {}\n\n# the token is ${TOKEN}\n", 3},
		{"reference with a default", "server:\n  admin_token: '${TOKEN:-none}'\n", 2},
		{"inside a list", "sources:\n  - name: main\n    brokers: ['${TOKEN}']\n", 3},
	}
	for _, place := range places {
		for _, tc := range values {
			t.Run(place.name+"/"+tc.name, func(t *testing.T) {
				path := writeConfig(t, place.text)
				code, stdout, stderr := execute([]string{"validate", "-c", path}, func(name string) (string, bool) {
					return tc.value, name == "TOKEN"
				})
				if code != 2 || stdout != "" {
					t.Fatalf("exit code = %d, stdout = %q; want 2 and an empty stdout\nstderr: %s", code, stdout, stderr)
				}
				want := fmt.Sprintf("%s:%d: ", path, place.line)
				if !strings.HasPrefix(stderr, want) || strings.Count(stderr, "\n") != 1 {
					t.Fatalf("stderr = %q, want one line that starts with %q", stderr, want)
				}
				reason := strings.TrimPrefix(stderr, want)
				if !strings.Contains(reason, "TOKEN") {
					t.Errorf("the reason %q does not name the variable", reason)
				}
				for _, piece := range []string{"xx", "zz", "ab\"", "#cd", "storage", "elsewhere", "engine", "workers"} {
					if strings.Contains(reason, piece) {
						t.Errorf("the reason %q holds %q of the value", reason, piece)
					}
				}
			})
		}
	}
}

// Any other value reaches its key as it is through a reference in single
// quotes.
func TestRunValidate_valueInSingleQuotes(t *testing.T) {
	path := writeConfig(t, "server:\n  admin_token: '${TOKEN}'\npipelines:\n  - {name: user-orders, entity_type: user}\n")
	for _, value := range []string{"a #b", "a: b", "*x", "[a]", "a, b"} {
		lookupEnv := func(string) (string, bool) { return value, true }
		if code, _, stderr := execute([]string{"validate", "-c", path}, lookupEnv); code != 0 {
			t.Errorf("exit code with the value %q = %d, want 0\nstderr: %s", value, code, stderr)
			continue
		}
		loaded, _, err := config.Load(path, lookupEnv)
		if err != nil {
			t.Fatalf("Load with the value %q: %v", value, err)
		}
		if loaded.Server.AdminToken != value {
			t.Errorf("server.admin_token = %q, want %q", loaded.Server.AdminToken, value)
		}
	}
}

// The example shows the way a reference is written: in single quotes.
func TestExample_referencesInSingleQuotes(t *testing.T) {
	text, err := os.ReadFile("../../examples/minimal.yaml")
	if err != nil {
		t.Fatal(err)
	}
	all := strings.Count(string(text), "${")
	quoted := regexp.MustCompile(`'\$\{[^'}]*\}'`).FindAllString(string(text), -1)
	if all == 0 || len(quoted) != all {
		t.Errorf("the example has %d references, %d of them in single quotes: %q", all, len(quoted), quoted)
	}
}

// An expression of thousands of patterns, each of them within the limits of
// one pattern, is turned down before it is compiled: compiled, it would take
// hundreds of megabytes.
func TestRunValidate_manyPatternsInOneExpression(t *testing.T) {
	patterns := make([]string, 2400)
	for i := range patterns {
		patterns[i] = fmt.Sprintf(`type matches "^x{0,1000}%d$"`, i)
	}
	text := "pipelines:\n  - name: user-orders\n    entity_type: user\n    when: '" + strings.Join(patterns, " || ") + "'\n"
	// The fifth pattern goes over the limit.
	fifth := strings.Index(strings.Join(patterns, " || "), patterns[4]) + len("type ") + 1
	checkRejected(t, text, "pipelines[0].when", "patterns too large", "10015", "10000", fmt.Sprintf("(1:%d)", fifth))
}

// Six short patterns that compile to tens of megabytes: every copy of the class
// of an anchored pattern counts.
func TestRunValidate_anchoredClasses(t *testing.T) {
	patterns := make([]string, 6)
	for i := range patterns {
		patterns[i] = `type matches "^\\pL{990}$"`
	}
	text := "pipelines:\n  - name: user-orders\n    entity_type: user\n    when: '" + strings.Join(patterns, " || ") + "'\n"
	checkRejected(t, text, "pipelines[0].when", "patterns too large", "10000", "(1:6)")
}
