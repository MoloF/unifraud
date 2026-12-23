package store

import "strings"

// PrefixState is the first part of the keys of entity states:
// s/<pipeline>/<field key>/<key>.
const PrefixState = "s"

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

// KeyPrefix builds the prefix for a Scan over the keys that have more parts
// after the given ones. It ends with "/", so a part that only starts with the
// same text is not in the walk.
func KeyPrefix(prefix string, parts ...string) []byte {
	return append(Key(prefix, parts...), '/')
}
