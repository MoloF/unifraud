package config

import (
	"testing"
	"time"
)

func TestParseDuration(t *testing.T) {
	cases := []struct {
		text string
		want time.Duration
	}{
		{"300ms", 300 * time.Millisecond},
		{"5s", 5 * time.Second},
		{"1h30m", 90 * time.Minute},
		{"7d", 7 * 24 * time.Hour},
		{"2w", 14 * 24 * time.Hour},
		{"1d12h", 36 * time.Hour},
		{"1w2d3h4m5s", 9*24*time.Hour + 3*time.Hour + 4*time.Minute + 5*time.Second},
		{"1.5d", 36 * time.Hour},
		{"0.5w", 84 * time.Hour},
		{"366d", 366 * 24 * time.Hour},
		{"1.5h", 90 * time.Minute},
		{"100us", 100 * time.Microsecond},
		{"100µs", 100 * time.Microsecond},
		{"10ns", 10 * time.Nanosecond},
		{"12h1d", 36 * time.Hour},
		{"+5s", 5 * time.Second},
		{"0", 0},
		{"0s", 0},
		{"0d", 0},
	}
	for _, tc := range cases {
		t.Run(tc.text, func(t *testing.T) {
			got, err := ParseDuration(tc.text)
			if err != nil {
				t.Fatalf("ParseDuration(%q): %v", tc.text, err)
			}
			if got != tc.want {
				t.Errorf("ParseDuration(%q) = %s, want %s", tc.text, got, tc.want)
			}
		})
	}
}

func TestParseDuration_error(t *testing.T) {
	cases := []struct {
		name string
		text string
	}{
		{"number without a unit", "5"},
		{"fraction without a unit", "1.5"},
		{"two zeros", "00"},
		{"last number without a unit", "1h30"},
		{"negative", "-5s"},
		{"negative days", "-1d"},
		{"negative zero", "-0"},
		{"negative part", "1h-30m"},
		{"empty", ""},
		{"sign only", "+"},
		{"unit only", "d"},
		{"unknown unit", "5x"},
		{"month", "1mo"},
		{"word", "soon"},
		{"space inside", "1 h"},
		{"space around", " 1h "},
		{"two points", "1.5.5d"},
		{"too long", "1000000w"},
		{"too long in sum", "106751d23h47m16s854ms775us808ns"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseDuration(tc.text)
			if err == nil {
				t.Fatalf("ParseDuration(%q) = %s, want an error", tc.text, got)
			}
		})
	}
}

func TestParseWindow(t *testing.T) {
	cases := []struct {
		text string
		want Window
	}{
		{"all", Window{All: true}},
		{"1h", Window{Length: time.Hour}},
		{"30d", Window{Length: 30 * 24 * time.Hour}},
		{"1500ms", Window{Length: 1500 * time.Millisecond}},
	}
	for _, tc := range cases {
		t.Run(tc.text, func(t *testing.T) {
			got, err := parseWindow(tc.text)
			if err != nil {
				t.Fatalf("parseWindow(%q): %v", tc.text, err)
			}
			if got != tc.want {
				t.Errorf("parseWindow(%q) = %+v, want %+v", tc.text, got, tc.want)
			}
		})
	}
	for _, text := range []string{"", "ALL", "forever", "10", "-1h"} {
		if got, err := parseWindow(text); err == nil {
			t.Errorf("parseWindow(%q) = %+v, want an error", text, got)
		}
	}
}
