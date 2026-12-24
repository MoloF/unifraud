package main

import (
	"fmt"
	"strings"
	"testing"
)

// TestRunValidate_outputs has every mistake in an output that the spec names,
// each alone and in the second output: validate ends with the code 2, and its one
// line has the path to the key and nothing of a value that may be a secret. The
// addresses of brokers are wrong in every way they may be wrong at a source.
func TestRunValidate_outputs(t *testing.T) {
	const secret = "s3cr3t"
	kafka := func(brokers, more string) string {
		return "{name: out, type: kafka, topic: results, brokers: " + brokers + more + "}"
	}
	webhook := func(address string) string {
		return "{name: out, type: webhook, secret: " + secret + "-key, url: '" + address + "'}"
	}
	stdout := func(more string) string { return "{name: out, type: stdout, " + more + "}" }
	login := func(more string) string { return kafka("[b:9092]", ", sasl: {"+more+"}") }
	for _, test := range []struct{ name, output, key string }{
		{"no name", "{type: stdout}", "name"},
		{"repeated name", "{name: first, type: stdout}", "name"},
		{"no type", "{name: out}", "type"},
		{"unknown type", "{name: out, type: email}", "type"},

		{"no brokers", "{name: out, type: kafka, topic: results}", "brokers"},
		{"empty list of brokers", kafka("[]", ""), "brokers"},
		{"empty address", kafka("['']", ""), "brokers[0]"},
		{"comma", kafka("['"+secret+":9092,b:9092']", ""), "brokers[0]"},
		{"no closing bracket", kafka("['[::1:9092', 'b:9092']", ""), "brokers[0]"},
		{"nothing between a bracket and a port", kafka("['[::1]9092']", ""), "brokers[0]"},
		{"empty port", kafka("['"+secret+":']", ""), "brokers[0]"},
		{"port that is a word", kafka("['"+secret+":kafka']", ""), "brokers[0]"},
		{"port with a sign", kafka("['"+secret+":-1']", ""), "brokers[0]"},
		{"port 0", kafka("['"+secret+":0']", ""), "brokers[0]"},
		{"port 65536", kafka("[b:9092, '"+secret+":65536']", ""), "brokers[1]"},
		{"address with a scheme", kafka("['kafka://"+secret+":9092']", ""), "brokers[0]"},
		{"no topic", "{name: out, type: kafka, brokers: [b:9092]}", "topic"},
		{"topic too long", "{name: out, type: kafka, brokers: [b:9092], topic: " + strings.Repeat("t", 250) + "}", "topic"},
		{"no mechanism", login("username: u, password: " + secret), "sasl.mechanism"},
		{"unknown mechanism", login("mechanism: gssapi, username: u, password: " + secret), "sasl.mechanism"},
		{"no username", login("mechanism: plain, password: " + secret), "sasl.username"},
		{"empty username", login("mechanism: plain, username: '', password: " + secret), "sasl.username"},
		{"no password", login("mechanism: plain, username: u"), "sasl.password"},
		{"empty password", login("mechanism: plain, username: u, password: ''"), "sasl.password"},

		{"no url", "{name: out, type: webhook, secret: " + secret + "}", "url"},
		{"url that does not parse", webhook("http://" + secret + "/%zz"), "url"},
		{"url with a broken port", webhook("http://host:" + secret + "/"), "url"},
		{"url without a scheme", webhook("host/" + secret), "url"},
		{"url of another scheme", webhook("ftp://host/" + secret), "url"},
		{"url without a host", webhook("https:///" + secret), "url"},

		{"no path", "{name: out, type: file}", "path"},

		{"unknown kind", stdout("kinds: [event]"), "kinds[0]"},
		{"unknown pipeline", stdout("pipelines: [user-orders, nobody]"), "pipelines[1]"},
		{"batch 0", stdout("batch: 0"), "batch"},
		{"batch below 0", stdout("batch: -5"), "batch"},
		{"timeout 0", stdout("timeout: 0"), "timeout"},
		{"timeout 0s", stdout("timeout: 0s"), "timeout"},
		{"retry.min 0", stdout("retry: {min: 0}"), "retry.min"},
		{"retry.min over retry.max", stdout("retry: {min: 10s, max: 9s}"), "retry.min"},
		{"retry.jitter below 0", stdout("retry: {jitter: -0.01}"), "retry.jitter"},
		{"retry.jitter 1", stdout("retry: {jitter: 1}"), "retry.jitter"},
	} {
		t.Run(test.name, func(t *testing.T) {
			text := orders("") + "outputs:\n  - {name: first, type: stdout}\n  - " + test.output + "\n"
			checkRejected(t, text, "outputs[1]."+test.key)
			if _, _, stderr := execute([]string{"validate", "-c", writeConfig(t, text)}, noEnv); strings.Contains(stderr, secret) {
				t.Errorf("the line has the value: %s", stderr)
			}
		})
	}
	for name, section := range map[string]string{
		"empty list": "outputs: []\n",
		"no section": "",
		"every type": fmt.Sprintf(`outputs:
  - {name: topic, type: kafka, brokers: ['b-1:9092', b-2, '[::1]:9092', '::1'], topic: results, kinds: [decision, case, verdict], sasl: {mechanism: scram-sha-256, username: u, password: %s}, tls: {ca_file: ca.pem}}
  - {name: hook, type: webhook, url: 'https://host:8443/hook', secret: %[1]s, pipelines: [user-orders], batch: 1, timeout: 1ms, retry: {min: 1ms, max: 1ms, jitter: 0}}
  - {name: file, type: file, path: out.jsonl}
  - {name: out, type: stdout}
`, secret),
	} {
		t.Run(name, func(t *testing.T) {
			path := writeConfig(t, orders("")+section)
			if code, stdout, stderr := execute([]string{"validate", "-c", path}, noEnv); code != exitOK || stdout != path+": ok\n" || stderr != "" {
				t.Errorf("exit code %d, stdout %q, stderr %q", code, stdout, stderr)
			}
		})
	}
}
