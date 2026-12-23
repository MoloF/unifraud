//go:build kafka

package source

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// brokersOfTests are the addresses of a real Kafka, through a comma.
func brokersOfTests() []string {
	if brokers := os.Getenv("UNIFRAUD_KAFKA_BROKERS"); brokers != "" {
		return strings.Split(brokers, ",")
	}
	return []string{"localhost:9092"}
}

// requireBroker fails the test when no broker answers: the tag kafka is given
// only where there is one, so a silent skip would hide that nothing was
// checked.
func requireBroker(t *testing.T, brokers []string) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatalf("open a client: %v", err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("no kafka at %v, see UNIFRAUD_KAFKA_BROKERS: %v", brokers, err)
	}
}

func TestBroker_cases(t *testing.T) {
	brokers := brokersOfTests()
	requireBroker(t, brokers)
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			tt.run(t, newCluster(t, brokers))
		})
	}
}
