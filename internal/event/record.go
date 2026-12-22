package event

import "time"

// Record is what a source delivers, raw and exactly as it arrived. Topic,
// Partition and Offset together name the record within its source.
type Record struct {
	// Source is the name of the source the record came from.
	Source string
	// Topic is the Kafka topic, or the topic named in the path of an HTTP
	// request.
	Topic string
	// Partition is the partition of the topic.
	Partition int32
	// Offset is the position of the record in its partition.
	Offset int64
	// Key is the key of the record; it may be empty.
	Key string
	// Headers are the headers of the record.
	Headers map[string]string
	// Value is the body of the record: one JSON document in UTF-8.
	Value []byte
	// Time is the time of the record as the source reported it.
	Time time.Time
}
