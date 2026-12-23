package source

import (
	"testing"
)

func TestKafka_cases(t *testing.T) {
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			checkGoroutines(t)
			c := newFakeCluster(t)
			tt.run(t, c)
		})
	}
}
