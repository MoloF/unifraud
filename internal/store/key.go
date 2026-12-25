package store

import "strings"

// The first parts of the keys, one for each kind of data.
const (
	// PrefixState starts the keys of entity states:
	// s/<pipeline>/<field key>/<key>.
	PrefixState = "s"
	// PrefixOffset starts the keys of the positions of sources:
	// o/<source>/<topic>/<partition>.
	PrefixOffset = "o"
	// PrefixDLQ starts the keys of the records whose mapping failed:
	// q/<t>/<source>/<topic>/<partition>/<offset>.
	PrefixDLQ = "q"
	// PrefixDecision starts the keys of decisions: d/<pipeline>/<id>.
	PrefixDecision = "d"
	// PrefixDecisionIndex starts the keys that find the decisions of an
	// entity: de/<pipeline>/<key>/<id>. The values are empty.
	PrefixDecisionIndex = "de"
	// PrefixHours starts the keys of the counters of a pipeline for an hour:
	// n/<pipeline>/<yyyymmddhh>.
	PrefixHours = "n"
	// PrefixOverlay starts the keys of the overlays of rules that hold now:
	// r/<pipeline>.
	PrefixOverlay = "r"
	// PrefixOverlayHistory starts the keys of every version of an overlay:
	// rh/<pipeline>/<version>.
	PrefixOverlayHistory = "rh"
	// PrefixPolicy starts the keys of the overrides of policies:
	// p/<pipeline>.
	PrefixPolicy = "p"
	// PrefixOutbox starts the keys of the messages that wait for an output:
	// x/<output>/<number>.
	PrefixOutbox = "x"
	// PrefixSamples starts the keys of the samples of a pipeline: the rows of
	// its reservoir, v/<pipeline>/r/<slot>, and the snapshots of the entities
	// with a label, v/<pipeline>/l/<label>/<value>/<time>/<key>.
	PrefixSamples = "v"
	// PrefixSampleCounts starts the keys of the counters of the samples:
	// vn/<pipeline>.
	PrefixSampleCounts = "vn"
	// PrefixBundle starts the keys of the bundles of models:
	// mb/<pipeline>/<version>.
	PrefixBundle = "mb"
	// PrefixRegistry starts the keys of the registries of models:
	// mr/<pipeline>.
	PrefixRegistry = "mr"
	// PrefixLabel starts the keys of the labels in force:
	// lc/<label>/<type of the entity>/<id>.
	PrefixLabel = "lc"
)

// partEscaper keeps "/" of the data apart from "/" of a key. "%" is escaped
// too, so that two different parts never give one text.
var partEscaper = strings.NewReplacer("%", "%25", "/", "%2F")

// Key builds a key: a prefix and its parts through "/", every part escaped.
func Key(prefix string, parts ...string) []byte {
	// Every event builds a key: the length is reserved at once, and only an
	// escaped part grows the key again.
	size := len(prefix)
	for _, part := range parts {
		size += 1 + len(part)
	}
	var key strings.Builder
	key.Grow(size)
	key.WriteString(prefix)
	for _, part := range parts {
		key.WriteByte('/')
		// WriteString of a strings.Builder never fails.
		_, _ = partEscaper.WriteString(&key, part)
	}
	return []byte(key.String())
}

// PartSize is the length a part takes in a key, in bytes: its own length after
// escaping, where "%" and "/" take three bytes each.
func PartSize(part string) int {
	return len(part) + 2*(strings.Count(part, "%")+strings.Count(part, "/"))
}

// KeyPrefix builds the prefix for a Scan over the keys that have more parts
// after the given ones. It ends with "/", so a part that only starts with the
// same text is not in the walk.
func KeyPrefix(prefix string, parts ...string) []byte {
	return append(Key(prefix, parts...), '/')
}
