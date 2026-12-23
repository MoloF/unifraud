package feature

import (
	"fmt"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
)

func TestNewWindow(t *testing.T) {
	const day = 24 * time.Hour
	cases := []struct {
		window  time.Duration
		buckets int
		width   time.Duration
		count   int64
	}{
		// The table of examples of the spec.
		{window: 10 * time.Minute, width: 30 * time.Second, count: 20},
		{window: time.Hour, width: 5 * time.Minute, count: 12},
		{window: 24 * time.Hour, width: time.Hour, count: 24},
		{window: 7 * day, width: 6 * time.Hour, count: 28},
		{window: 30 * day, width: day, count: 30},
		{window: 90 * day, width: 3 * day, count: 30},
		{window: 366 * day, width: 13 * day, count: 29},
		{window: time.Hour, buckets: 60, width: time.Minute, count: 60},

		// The longest window of every round width, and a second more.
		{window: time.Second, width: time.Second, count: 1},
		{window: 30 * time.Second, width: time.Second, count: 30},
		{window: 31 * time.Second, width: 5 * time.Second, count: 7},
		{window: 150 * time.Second, width: 5 * time.Second, count: 30},
		{window: 151 * time.Second, width: 10 * time.Second, count: 16},
		{window: 5 * time.Minute, width: 10 * time.Second, count: 30},
		{window: 15 * time.Minute, width: 30 * time.Second, count: 30},
		{window: 30 * time.Minute, width: time.Minute, count: 30},
		{window: 150 * time.Minute, width: 5 * time.Minute, count: 30},
		{window: 5 * time.Hour, width: 10 * time.Minute, count: 30},
		{window: 450 * time.Minute, width: 15 * time.Minute, count: 30},
		{window: 15 * time.Hour, width: 30 * time.Minute, count: 30},
		{window: 30 * time.Hour, width: time.Hour, count: 30},
		{window: 60 * time.Hour, width: 2 * time.Hour, count: 30},
		{window: 180 * time.Hour, width: 6 * time.Hour, count: 30},
		{window: 15 * day, width: 12 * time.Hour, count: 30},
		{window: 30*day + time.Second, width: 2 * day, count: 16},
		{window: 60*day + time.Second, width: 3 * day, count: 21},

		{window: 5*time.Minute + time.Second, width: 30 * time.Second, count: 11},
		{window: 15*time.Minute + time.Second, width: time.Minute, count: 16},
		{window: 30*time.Minute + time.Second, width: 5 * time.Minute, count: 7},
		{window: 150*time.Minute + time.Second, width: 10 * time.Minute, count: 16},
		{window: 5*time.Hour + time.Second, width: 15 * time.Minute, count: 21},
		{window: 450*time.Minute + time.Second, width: 30 * time.Minute, count: 16},
		{window: 15*time.Hour + time.Second, width: time.Hour, count: 16},
		{window: 30*time.Hour + time.Second, width: 2 * time.Hour, count: 16},
		{window: 60*time.Hour + time.Second, width: 6 * time.Hour, count: 11},
		{window: 180*time.Hour + time.Second, width: 12 * time.Hour, count: 16},
		{window: 15*day + time.Second, width: day, count: 16},

		{window: 366 * day, buckets: 1, width: 366 * day, count: 1},
		{window: 240 * time.Second, buckets: 240, width: time.Second, count: 240},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%s by %d", tc.window, tc.buckets), func(t *testing.T) {
			got, err := newWindow(config.Window{Length: tc.window}, tc.buckets)
			if err != nil {
				t.Fatalf("newWindow: %v", err)
			}
			if got.width != int64(tc.width/time.Second) || got.count != tc.count {
				t.Errorf("width %d s, %d buckets; want %d s, %d", got.width, got.count, int64(tc.width/time.Second), tc.count)
			}
		})
	}
}

// The check of the config turns these down; here they must not divide by
// zero.
func TestNewWindow_error(t *testing.T) {
	cases := []struct {
		window  time.Duration
		buckets int
	}{
		{window: 0},
		{window: time.Millisecond},
		{window: time.Second, buckets: 2},
		{window: time.Hour, buckets: 7},
		{window: time.Hour, buckets: -1},
	}
	for _, tc := range cases {
		if got, err := newWindow(config.Window{Length: tc.window}, tc.buckets); err == nil {
			t.Errorf("window %s, buckets %d: got %+v, want an error", tc.window, tc.buckets, got)
		}
	}
}

func TestWindowIndex(t *testing.T) {
	hour := window{seconds: 3600, width: 3600, count: 1}
	cases := []struct {
		moment time.Time
		want   int64
	}{
		{time.Unix(0, 0), 0},
		{time.Unix(3599, 999_999_999), 0},
		{time.Unix(3600, 0), 1},
		// Before the epoch the division still rounds down.
		{time.Unix(0, -1), -1},
		{time.Unix(-3600, 0), -1},
		{time.Unix(-3601, 0), -2},
	}
	for _, tc := range cases {
		if got := hour.index(tc.moment); got != tc.want {
			t.Errorf("index(%s) = %d, want %d", tc.moment.UTC(), got, tc.want)
		}
	}
	if got := (window{all: true}).index(start); got != 0 {
		t.Errorf("index of the window of all time = %d, want 0", got)
	}
}
