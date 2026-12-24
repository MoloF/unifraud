package output

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/MoloF/unifraud/internal/store"
)

// Message is a message that waits in the queue of an output.
type Message struct {
	// Number is the place in the queue: the first message ever has 1.
	Number uint64
	// ID is the stable ID of the message, Entity the ID of its entity.
	ID     string
	Entity string
	// At is when the message came into the queue, by the clock of the server.
	At time.Time
	// Body is the message itself, one line of JSON without a line break.
	Body []byte
}

// entryVersion is the version of the header of a message in the storage.
const entryVersion = 1

// header is the first line of a value of a queue. The body stands after it as
// it is: in a field of JSON it would be encoded a second time, and whether a
// message goes out byte for byte would depend on that.
//
// The fields are pointers to tell a field that is not there from an empty one.
type header struct {
	Version *int    `json:"v"`
	ID      *string `json:"id"`
	Entity  *string `json:"entity"`
	At      *Time   `json:"at"`
}

// encodeEntry returns the value of a queue for a message.
func encodeEntry(id, entity string, at time.Time, body []byte) ([]byte, error) {
	version := entryVersion
	first, err := store.EncodeJSON(header{Version: &version, ID: &id, Entity: &entity, At: &Time{at}})
	if err != nil {
		return nil, fmt.Errorf("encode the header of message %s: %w", id, err)
	}
	value := make([]byte, 0, len(first)+1+len(body))
	value = append(value, first...)
	value = append(value, '\n')
	return append(value, body...), nil
}

// decodeEntry reads a message of a queue. An error names the key and does not
// cite the value: it holds data of events.
func decodeEntry(key, value []byte) (Message, error) {
	_, number, err := decodeKey(key)
	if err != nil {
		return Message{}, err
	}
	first, body, ok := bytes.Cut(value, []byte("\n"))
	if !ok {
		return Message{}, fmt.Errorf("read %s: the header has no end", key)
	}
	var read header
	if err := store.DecodeVersionedJSON(first, entryVersion, &read); err != nil {
		return Message{}, fmt.Errorf("read %s: %w", key, err)
	}
	if read.ID == nil || read.Entity == nil || read.At == nil {
		return Message{}, fmt.Errorf("read %s: the header has no id, entity or at", key)
	}
	if len(body) == 0 {
		return Message{}, fmt.Errorf("read %s: the message is empty", key)
	}
	return Message{Number: number, ID: *read.ID, Entity: *read.Entity, At: read.At.Time, Body: bytes.Clone(body)}, nil
}

// numberSize is how many digits a number has in a key: with the same size for
// all, the keys go in the order of the numbers.
const numberSize = 20

func entryKey(output string, number uint64) []byte {
	return store.Key(store.PrefixOutbox, output, fmt.Sprintf("%0*d", numberSize, number))
}

// decodeKey returns the output and the number of a key of a queue. The numbers
// start from 1.
func decodeKey(key []byte) (output string, number uint64, err error) {
	rest, ok := bytes.CutPrefix(key, store.KeyPrefix(store.PrefixOutbox))
	name, digits, cut := bytes.Cut(rest, []byte("/"))
	if ok && cut && len(digits) == numberSize {
		// ParseUint takes nothing but digits.
		if number, err = strconv.ParseUint(string(digits), 10, 64); err == nil && number > 0 {
			return string(name), number, nil
		}
	}
	return "", 0, fmt.Errorf("read %s: %w", key, errNoNumber)
}

var errNoNumber = errors.New("the key does not end with a number of 20 digits from 1 on")
