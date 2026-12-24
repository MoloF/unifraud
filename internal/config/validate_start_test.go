package config

import (
	"strings"
	"testing"
)

const (
	oneSource = "sources:\n  - {name: main, type: kafka, brokers: [b:9092], "
	oneRoute  = "event: {type: seen, entity: {type: user, id: =body.id}}}\n"
)

// Every config below has one value the engine does not start with, whatever the
// machine is: the check finds it, and the reason does not quote it, for it may
// come from a variable of the environment.
func TestValidate_start(t *testing.T) {
	listen := func(address string) string { return "server: {listen: '" + address + "'}\n" }
	long := strings.Repeat("x", maxTopicSize+1)
	const (
		notAnAddress = "is not an address"
		port         = "the port is not a number from 0 to 65535"
		host         = "the host is neither"
		tooLong      = "too long: it takes 250 bytes, the limit is 249"
	)
	cases := []struct {
		name   string
		text   string
		key    string
		reason string
	}{
		{"listen without a port", listen("xx-host"), "server.listen", notAnAddress},
		{"listen of a port alone", listen("8080"), "server.listen", notAnAddress},
		{"empty listen", listen(""), "server.listen", notAnAddress},
		{"listen with two ports", listen("xx-host:80:81"), "server.listen", notAnAddress},
		{"listen of IPv6 without brackets", listen("::1:8080"), "server.listen", notAnAddress},
		{"listen without the closing bracket", listen("[::1:8080"), "server.listen", notAnAddress},
		{"listen of a URL", listen("http://xx-host:80"), "server.listen", notAnAddress},
		{"listen on a port over the largest", listen("127.0.0.1:65536"), "server.listen", port},
		{"listen on a port over any number", listen(":99999999999999999999"), "server.listen", port},
		{"listen on a negative port", listen(":-1"), "server.listen", port},
		{"listen on a port with a sign", listen(":+80"), "server.listen", port},
		{"listen on an empty port", listen("127.0.0.1:"), "server.listen", port},
		{"listen on a port with a space", listen(":80 "), "server.listen", port},
		{"listen on the name of a service", listen(":http"), "server.listen", port},
		{"listen on any host by a star", listen("*:8080"), "server.listen", host},
		{"listen on a host with a space", listen("xx host:8080"), "server.listen", host},
		{"listen on a host in brackets that is no address", listen("[::xx]:8080"), "server.listen", host},

		{"topic of a source over the limit", oneSource + "topics: [a, " + long + "]}\n", "sources[0].topics[1]", tooLong},
		{"pattern of a source over the limit", oneSource + "topics: ['*" + long + "*']}\n", "sources[0].topics[0]", tooLong},
		{"topic in characters of two bytes", oneSource + "topics: [" + strings.Repeat("é", 125) + "]}\n", "sources[0].topics[0]", tooLong},
		{"topic of a route over the limit", "routes:\n  - {name: seen, topics: [a, " + long + "], " + oneRoute, "routes[0].topics[1]", tooLong},
		{"topic of a route that a source reads", oneSource + "}\nroutes:\n  - {name: seen, topics: [" + long + "], " + oneRoute, "routes[0].topics[0]", tooLong},
		{"dlq_topic over the limit", oneSource + "topics: [a], dlq_topic: " + long + "}\n", "sources[0].dlq_topic", tooLong},
		// It is a name and not a pattern.
		{"dlq_topic over the limit with a star", oneSource + "topics: [a], dlq_topic: '*" + long[1:] + "'}\n", "sources[0].dlq_topic", tooLong},
		{"group over the limit", oneSource + "topics: [a], group: " + strings.Repeat("x", maxGroupSize+1) + "}\n", "sources[0].group", "too long: it takes 16383 bytes, the limit is 16382"},

		{"empty path", "storage: {path: ''}\n", "storage.path", "is empty"},
		{"path with a zero byte", "storage: {path: \"xx\\0yy\"}\n", "storage.path", "zero byte"},
		{"workers over the limit", "engine: {workers: 1025}\n", "engine.workers", "expected from 0 to 1024"},
		{"workers over any memory", "engine: {workers: 9223372036854775807}\n", "engine.workers", "expected from 0 to 1024"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, problems := read([]byte(tc.text), lookup(nil))
			if len(problems) != 1 {
				t.Fatalf("read gave %d problems, want 1: %+v", len(problems), problems)
			}
			if problems[0].Key != tc.key || !strings.Contains(problems[0].Reason, tc.reason) {
				t.Errorf("problem %q: %q, want %q: %q", problems[0].Key, problems[0].Reason, tc.key, tc.reason)
			}
			if strings.Contains(problems[0].Reason, "xx") {
				t.Errorf("the reason %q quotes the value", problems[0].Reason)
			}
		})
	}
}

// The values close to the ones above that the engine starts with.
func TestValidate_startAtTheLimits(t *testing.T) {
	long := strings.Repeat("x", maxTopicSize)
	for name, text := range map[string]string{
		"any host":                 "server: {listen: ':8080'}\n",
		"any free port":            "server: {listen: '127.0.0.1:0'}\n",
		"largest port":             "server: {listen: 'localhost:65535'}\n",
		"IPv6":                     "server: {listen: '[::1]:8080'}\n",
		"IPv6 with a zone":         "server: {listen: '[fe80::1%en0]:8080'}\n",
		"every IPv6":               "server: {listen: '[::]:8080'}\n",
		"name of a host":           "server: {listen: 'my_host-1.example.com.:8080'}\n",
		"address from a variable":  "server: {listen: '${HOST:-}:${PORT:-8080}'}\n",
		"longest names":            oneSource + "topics: [" + long + "], dlq_topic: " + strings.Repeat("y", maxTopicSize) + ", group: " + strings.Repeat("x", maxGroupSize) + "}\n",
		"longest pattern":          oneSource + "topics: ['*" + long + "*']}\n",
		"longest topic of a route": "routes:\n  - {name: seen, topics: [" + long + "], " + oneRoute,
		"memory without a path":    "storage: {in_memory: true, path: ''}\n",
		"most workers":             "engine: {workers: 1024}\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, problems := read([]byte(text), lookup(nil)); len(problems) > 0 {
				t.Errorf("read: %+v", problems)
			}
		})
	}
}
