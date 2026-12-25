//go:build kafka

package output

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// TestKafkaBroker_output runs the cases on a real Kafka, whose addresses stand
// in UNIFRAUD_KAFKA_BROKERS through a comma. The tag kafka is given only where
// there is one, so without an answer the test fails: a silent skip would hide
// that nothing was checked.
func TestKafkaBroker_output(t *testing.T) {
	brokers := []string{"localhost:9092"}
	if listed := os.Getenv("UNIFRAUD_KAFKA_BROKERS"); listed != "" {
		brokers = strings.Split(listed, ",")
	}
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("open a client: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = client.Ping(ctx)
	// The cases look for clients that are left behind.
	client.Close()
	if err != nil {
		t.Fatalf("no kafka at %v, see UNIFRAUD_KAFKA_BROKERS: %v", brokers, err)
	}
	for _, tt := range kafkaCases {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			tt.run(t, newCluster(t, brokers))
		})
	}
}
