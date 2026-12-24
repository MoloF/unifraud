package event

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"time"
)

// TimeLayout is how the engine writes a moment for people and for other
// systems: RFC 3339 with milliseconds, for a time in UTC.
const TimeLayout = "2006-01-02T15:04:05.000Z07:00"

// The magnitude of a Unix time tells its unit: below millisFrom it is
// seconds, then milliseconds, microseconds and, from nanosFrom, nanoseconds.
const (
	millisFrom = 100_000_000_000         // 1e11
	microsFrom = 100_000_000_000_000     // 1e14
	nanosFrom  = 100_000_000_000_000_000 // 1e17
)

// timeLayouts are the accepted forms of a time string, tried in order. A
// layout without a zone reads the string as UTC. Fractions of a second are
// optional in every form with a time of day.
var timeLayouts = []string{
	"2006-01-02T15:04:05.999999999Z07:00",
	"2006-01-02T15:04:05.999999999Z0700",
	"2006-01-02 15:04:05.999999999Z07:00",
	"2006-01-02 15:04:05.999999999Z0700",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04:05.999999999",
	"2006-01-02",
}

// timeShape is the shape of the accepted forms of a time string: a date, then
// maybe a time of day after "T" or a space, with a fraction of a second of
// one to nine digits after a point and with a zone, "Z" or an offset with or
// without a colon. An offset has hours from 00 to 23 and minutes from 00 to
// 59, as RFC 3339 writes it.
//
// The shape is checked before the layouts because time.Parse takes more than
// the layouts say: a comma for the point of a fraction, an hour of one digit,
// digits of a fraction past the ninth, which it drops, and an offset of 24
// hours or of 60 minutes, by which it moves the moment.
var timeShape = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]([01]\d|2[0-3]):?[0-5]\d)?)?$`)

// ParseTime reads the time of an event or a label from a value of a record: a
// string in one of the accepted forms, or Unix time given as a number or as a
// string that is a number. The unit of Unix time follows from its magnitude.
// The result is in UTC and passes CheckYear.
//
// The error never quotes the value: it may be any field of a record.
func ParseTime(value any) (time.Time, error) {
	t, err := readTime(value)
	if err == nil {
		err = CheckYear(t)
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("parse time: %w", err)
	}
	return t, nil
}

// CheckYear returns an error for a moment that RFC 3339 has no form for: its
// year in UTC is outside of 0000 to 9999. No message could carry it.
func CheckYear(t time.Time) error {
	if year := t.UTC().Year(); year < 0 || year > 9999 {
		return errors.New("the year of the time is not from 0000 to 9999")
	}
	return nil
}

func readTime(value any) (time.Time, error) {
	switch v := value.(type) {
	case string:
		return parseTimeString(v)
	case int:
		return unixFromInt(int64(v)), nil
	case int64:
		return unixFromInt(v), nil
	case float64:
		return unixFromFloat(v)
	}
	return time.Time{}, fmt.Errorf("a value of type %T is not a time", value)
}

func parseTimeString(s string) (time.Time, error) {
	if isNumber(s) {
		return unixFromString(s)
	}
	if timeShape.MatchString(s) {
		// The layouts check what the shape does not: the ranges of the
		// month, the day, the hour and the rest.
		for _, layout := range timeLayouts {
			t, err := time.Parse(layout, s)
			if err == nil {
				return t.UTC(), nil
			}
		}
	}
	return time.Time{}, errors.New("the string is not in a known time form")
}

// isNumber reports whether s is a decimal number from the first character to
// the last: an optional sign, digits, an optional fraction after a point and
// an optional exponent.
func isNumber(s string) bool {
	i := 0
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		i++
	}
	start := i
	for i < len(s) && isDigit(s[i]) {
		i++
	}
	if i == start {
		return false
	}
	if i < len(s) && s[i] == '.' {
		i++
		start = i
		for i < len(s) && isDigit(s[i]) {
			i++
		}
		if i == start {
			return false
		}
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		start = i
		for i < len(s) && isDigit(s[i]) {
			i++
		}
		if i == start {
			return false
		}
	}
	return i == len(s)
}

func isDigit(c byte) bool {
	return c >= '0' && c <= '9'
}

// unixFromString reads a string that isNumber accepted. A whole number goes
// through integers, so that nanoseconds keep every digit.
func unixFromString(s string) (time.Time, error) {
	if n, err := strconv.ParseInt(s, 10, 64); err == nil {
		return unixFromInt(n), nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return time.Time{}, errors.New("the number is out of range")
	}
	return unixFromFloat(f)
}

func unixFromInt(n int64) time.Time {
	// The magnitude is taken as unsigned: the smallest int64 has no positive
	// counterpart.
	magnitude := uint64(n)
	if n < 0 {
		magnitude = uint64(-(n + 1)) + 1
	}
	switch {
	case magnitude < millisFrom:
		return time.Unix(n, 0).UTC()
	case magnitude < microsFrom:
		return time.UnixMilli(n).UTC()
	case magnitude < nanosFrom:
		return time.UnixMicro(n).UTC()
	}
	return time.Unix(0, n).UTC()
}

func unixFromFloat(f float64) (time.Time, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return time.Time{}, errors.New("the number is not finite")
	}
	if f < math.MinInt64 || f >= math.MaxInt64 {
		return time.Time{}, errors.New("the number is out of range")
	}
	whole, fraction := math.Modf(f)
	if fraction == 0 {
		return unixFromInt(int64(whole)), nil
	}
	// A number with a fraction: the whole part picks the unit and the
	// fraction adds what is left of it, in nanoseconds.
	magnitude := math.Abs(whole)
	switch {
	case magnitude < millisFrom:
		return time.Unix(int64(whole), int64(math.Round(fraction*1e9))).UTC(), nil
	case magnitude < microsFrom:
		return time.UnixMilli(int64(whole)).Add(time.Duration(math.Round(fraction * 1e6))).UTC(), nil
	}
	// What is left is microseconds: a float64 of the magnitude of
	// nanoseconds has no fraction.
	return time.UnixMicro(int64(whole)).Add(time.Duration(math.Round(fraction * 1e3))).UTC(), nil
}
