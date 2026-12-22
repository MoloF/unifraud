package event

import (
	"strings"
	"testing"
	"time"
)

// Every accepted form of a time string is a date, a separator, a time of day,
// maybe a fraction of a second and maybe a zone. The test goes over every
// combination of these parts, so that a check of the shape of the string does
// not lose one of them.
func TestParseTime_everyCombination(t *testing.T) {
	separators := []string{"T", " "}
	// A fraction of one to nine digits, and none.
	fractions := []string{"", ".2", ".25", ".250", ".2500", ".25000", ".250000", ".2500000", ".25000000", ".250000000", ".000000001", ".999999999"}
	zones := []struct {
		text string
		// east is how far the zone is ahead of UTC.
		east time.Duration
	}{
		{"", 0},
		{"Z", 0},
		{"+00:00", 0},
		{"-00:00", 0},
		{"+0000", 0},
		{"+03:00", 3 * time.Hour},
		{"-03:00", -3 * time.Hour},
		{"+0300", 3 * time.Hour},
		{"-0300", -3 * time.Hour},
		{"+05:30", 5*time.Hour + 30*time.Minute},
		{"-1145", -(11*time.Hour + 45*time.Minute)},
		{"+14:00", 14 * time.Hour},
		{"+23:59", 23*time.Hour + 59*time.Minute},
		{"-23:59", -(23*time.Hour + 59*time.Minute)},
	}
	for _, separator := range separators {
		for _, fraction := range fractions {
			for _, zone := range zones {
				value := "2026-03-03" + separator + "12:15:00" + fraction + zone.text
				t.Run(value, func(t *testing.T) {
					nanoseconds := 0
					if fraction != "" {
						// ".25" is 250 000 000 ns: the digits, padded to nine.
						digits := fraction[1:] + strings.Repeat("0", 9-len(fraction[1:]))
						for _, digit := range digits {
							nanoseconds = nanoseconds*10 + int(digit-'0')
						}
					}
					want := time.Date(2026, 3, 3, 12, 15, 0, nanoseconds, time.UTC).Add(-zone.east)
					got, err := ParseTime(value)
					if err != nil {
						t.Fatalf("ParseTime(%q): %v", value, err)
					}
					if !got.Equal(want) {
						t.Errorf("ParseTime(%q) = %s, want %s", value, got.Format(time.RFC3339Nano), want.Format(time.RFC3339Nano))
					}
					if got.Location() != time.UTC {
						t.Errorf("ParseTime(%q) is in %s, want UTC", value, got.Location())
					}
				})
			}
		}
	}
}

// An offset of RFC 3339 has hours from 00 to 23 and minutes from 00 to 59.
// Anything past them is not a time: time.Parse takes 24 hours and 60 minutes
// and moves the moment by them.
func TestParseTime_offsetOutOfRange(t *testing.T) {
	offsets := []string{"+24:00", "-24:00", "+2400", "-2400", "+24:30", "+00:60", "+0060", "-12:60", "+23:60", "+24:60"}
	for _, separator := range []string{"T", " "} {
		for _, offset := range offsets {
			value := "2026-03-03" + separator + "12:15:00" + offset
			t.Run(value, func(t *testing.T) {
				got, err := ParseTime(value)
				if err == nil {
					t.Fatalf("ParseTime(%q) = %s, want an error", value, got.Format(time.RFC3339Nano))
				}
			})
		}
	}
}
