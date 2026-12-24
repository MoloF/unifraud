package event

import (
	"math"
	"testing"
	"time"
)

func TestParseTime(t *testing.T) {
	morning := time.Date(2026, 3, 3, 9, 15, 0, 0, time.UTC)
	quarter := morning.Add(250 * time.Millisecond)
	// The moment where a number stops being read in one unit and starts being
	// read in the next one: 1e11 ms, 1e14 us and 1e17 ns are all this moment.
	turn := time.Date(1973, 3, 3, 9, 46, 40, 0, time.UTC)
	// The bounds of the years that RFC 3339 writes with four digits. No number
	// comes to the upper one: every unit ends in the year 5138 or before.
	yearZero, yearTenThousand := time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)

	cases := []struct {
		name  string
		value any
		want  time.Time
	}{
		{"rfc 3339 utc", "2026-03-03T09:15:00Z", morning},
		{"rfc 3339 offset and fraction", "2026-03-03T12:15:00.250+03:00", quarter},
		{"rfc 3339 nanoseconds", "2026-03-03T09:15:00.000000001Z", morning.Add(time.Nanosecond)},
		{"offset without colon", "2026-03-03T12:15:00+0300", morning},
		{"offset without colon and fraction", "2026-03-03T12:15:00.250+0300", quarter},
		{"space instead of T", "2026-03-03 09:15:00Z", morning},
		{"space and offset", "2026-03-03 12:15:00+03:00", morning},
		{"space and offset without colon", "2026-03-03 12:15:00+0300", morning},
		{"no zone is utc", "2026-03-03T09:15:00", morning},
		{"no zone, space and fraction", "2026-03-03 09:15:00.250", quarter},
		{"date only is midnight utc", "2026-03-03", time.Date(2026, 3, 3, 0, 0, 0, 0, time.UTC)},

		{"seconds as int64", int64(1772529300), morning},
		{"seconds as int", 1772529300, morning},
		{"seconds as float64", float64(1772529300), morning},
		{"seconds as string", "1772529300", morning},
		{"seconds with fraction", 1772529300.25, quarter},
		{"seconds with fraction as string", "1772529300.25", quarter},
		{"milliseconds as int64", int64(1772529300250), quarter},
		{"milliseconds as float64", float64(1772529300250), quarter},
		{"milliseconds as string", "1772529300250", quarter},
		{"microseconds as int64", int64(1772529300250000), quarter},
		{"microseconds as float64", float64(1772529300250000), quarter},
		{"microseconds as string", "1772529300250000", quarter},
		{"nanoseconds as int64", int64(1772529300250000000), quarter},
		{"nanoseconds as string", "1772529300250000000", quarter},
		{"nanoseconds keep every digit", "1772529300250000001", quarter.Add(time.Nanosecond)},

		{"last second before milliseconds", int64(99_999_999_999), time.Unix(99_999_999_999, 0).UTC()},
		{"1e11 is milliseconds", int64(100_000_000_000), turn},
		{"1e11 as float64", 1e11, turn},
		{"1e11 as string", "100000000000", turn},
		{"1e11 with exponent as string", "1e11", turn},
		{"last millisecond before microseconds", int64(99_999_999_999_999), time.UnixMilli(99_999_999_999_999).UTC()},
		{"1e14 is microseconds", int64(100_000_000_000_000), turn},
		{"1e14 as float64", 1e14, turn},
		{"1e14 as string", "100000000000000", turn},
		{"last microsecond before nanoseconds", int64(99_999_999_999_999_999), time.UnixMicro(99_999_999_999_999_999).UTC()},
		{"1e17 is nanoseconds", int64(100_000_000_000_000_000), turn},
		{"1e17 as float64", 1e17, turn},
		{"1e17 as string", "100000000000000000", turn},

		{"zero", 0, time.Unix(0, 0).UTC()},
		{"negative seconds", int64(-1), time.Date(1969, 12, 31, 23, 59, 59, 0, time.UTC)},
		{"negative milliseconds", int64(-100_000_000_000), time.UnixMilli(-100_000_000_000).UTC()},
		{"negative fraction", -0.5, time.Date(1969, 12, 31, 23, 59, 59, 500_000_000, time.UTC)},
		{"smallest int64 is nanoseconds", int64(math.MinInt64), time.Unix(0, math.MinInt64).UTC()},

		{"first moment", "0000-01-01T00:00:00Z", yearZero},
		{"first moment by an offset", "0000-01-01T03:00:00+03:00", yearZero},
		{"first moment as seconds", int64(-62_167_219_200), yearZero},
		{"first moment as seconds in a string", "-62167219200", yearZero},
		{"first moment as seconds in a float64", -62_167_219_200.0, yearZero},
		{"first moment as milliseconds", int64(-62_167_219_200_000), yearZero},
		{"first moment as microseconds", int64(-62_167_219_200_000_000), yearZero},
		{"last moment", "9999-12-31T23:59:59.999999999Z", yearTenThousand.Add(-time.Nanosecond)},
		{"last second by an offset", "9999-12-31T22:59:59-01:00", yearTenThousand.Add(-time.Second)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseTime(tc.value)
			if err != nil {
				t.Fatalf("ParseTime(%#v): %v", tc.value, err)
			}
			if !got.Equal(tc.want) {
				t.Errorf("ParseTime(%#v) = %s, want %s", tc.value, got.Format(time.RFC3339Nano), tc.want.Format(time.RFC3339Nano))
			}
			if got.Location() != time.UTC {
				t.Errorf("ParseTime(%#v) is in %s, want UTC", tc.value, got.Location())
			}
		})
	}
}

func TestParseTime_notATime(t *testing.T) {
	cases := []struct {
		name  string
		value any
	}{
		{"empty string", ""},
		{"word", "yesterday"},
		{"day first", "03.03.2026"},
		{"hour out of range", "2026-03-03T25:00:00Z"},
		{"month out of range", "2026-13-03"},
		{"time without date", "09:15:00"},
		{"space around", " 2026-03-03 "},
		{"comma before the fraction", "2026-03-03T09:15:00,250Z"},
		{"comma before the fraction, no zone", "2026-03-03 09:15:00,250"},
		{"hour of one digit", "2026-03-03T9:15:00Z"},
		{"fraction finer than a nanosecond", "2026-03-03T09:15:00.1234567891Z"},
		{"point without a fraction", "2026-03-03T09:15:00.Z"},
		{"date with a zone", "2026-03-03Z"},
		{"offset of hours only", "2026-03-03T12:15:00+03"},
		{"lower-case t", "2026-03-03t09:15:00Z"},
		{"hexadecimal", "0x10"},
		{"comma as point", "1772529300,25"},
		{"infinity as string", "inf"},
		{"number too large", "1e30"},
		{"year below zero by an offset", "0000-01-01T00:00:00+00:01"},
		{"year below zero in seconds", int64(-62_167_219_201)},
		{"year below zero in seconds as int", -99_999_999_999},
		{"year below zero in seconds as string", "-62167219201"},
		{"year below zero in seconds with a fraction", -62_167_219_200.5},
		{"year below zero in milliseconds", int64(-62_167_219_200_001)},
		{"year below zero in microseconds", int64(-62_167_219_200_000_001)},
		{"year of five digits", "10000-01-01"},
		{"year of five digits by an offset", "9999-12-31T23:59:59-00:01"},
		{"not a number", math.NaN()},
		{"infinity", math.Inf(1)},
		{"float out of range", 1e30},
		{"bool", true},
		{"nil", nil},
		{"list", []any{"2026-03-03"}},
		{"object", map[string]any{"time": "2026-03-03"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseTime(tc.value)
			if err == nil {
				t.Fatalf("ParseTime(%#v) = %s, want an error", tc.value, got.Format(time.RFC3339Nano))
			}
		})
	}
}

func TestLevel_Valid(t *testing.T) {
	for _, level := range []Level{LevelNone, LevelFlag, LevelAct} {
		if !level.Valid() {
			t.Errorf("Level(%q).Valid() = false, want true", level)
		}
	}
	for _, level := range []Level{"", "FLAG", "block"} {
		if level.Valid() {
			t.Errorf("Level(%q).Valid() = true, want false", level)
		}
	}
}

func TestMode_Valid(t *testing.T) {
	for _, mode := range []Mode{ModeShadow, ModeAdvisory, ModeActive} {
		if !mode.Valid() {
			t.Errorf("Mode(%q).Valid() = false, want true", mode)
		}
	}
	for _, mode := range []Mode{"", "Active", "passive"} {
		if mode.Valid() {
			t.Errorf("Mode(%q).Valid() = true, want false", mode)
		}
	}
}
