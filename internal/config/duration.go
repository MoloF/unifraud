package config

import (
	"errors"
	"math"
	"strconv"
	"time"
)

// Fixed lengths of the two units the config adds to the Go format: the
// calendar and time zones take no part in them.
const (
	day  = 24 * time.Hour
	week = 7 * day
)

// ParseDuration reads a duration of the config: the Go format ("300ms",
// "1h30m") with two more units, "d" for 24 hours and "w" for 7 days ("7d",
// "2w", "1d12h"). "0" is zero. A number without a unit and a negative
// duration are errors.
func ParseDuration(text string) (time.Duration, error) {
	if text == "0" {
		return 0, nil
	}
	if text == "" {
		return 0, errors.New("empty duration")
	}
	if text[0] == '-' {
		return 0, errors.New("negative duration")
	}
	rest := text
	if rest[0] == '+' {
		rest = rest[1:]
	}
	if rest == "" {
		return 0, errors.New("invalid duration")
	}
	var total time.Duration
	for rest != "" {
		digits := 0
		for digits < len(rest) && isNumberPart(rest[digits]) {
			digits++
		}
		if digits == 0 {
			return 0, errors.New("invalid duration")
		}
		letters := digits
		for letters < len(rest) && !isNumberPart(rest[letters]) {
			letters++
		}
		number, unit := rest[:digits], rest[digits:letters]
		rest = rest[letters:]
		if unit == "" {
			return 0, errors.New("duration without a unit")
		}
		part, err := parsePart(number, unit)
		if err != nil {
			return 0, err
		}
		if part > math.MaxInt64-total {
			return 0, errors.New("duration is too long")
		}
		total += part
	}
	return total, nil
}

func isNumberPart(c byte) bool {
	return (c >= '0' && c <= '9') || c == '.'
}

// parsePart reads one number with its unit. Days and weeks are multiplied
// here; every other unit is left to the Go parser.
func parsePart(number string, unit string) (time.Duration, error) {
	var length time.Duration
	switch unit {
	case "d":
		length = day
	case "w":
		length = week
	default:
		part, err := time.ParseDuration(number + unit)
		if err != nil {
			return 0, errors.New("invalid duration: the units are ns, us, ms, s, m, h, d and w")
		}
		return part, nil
	}
	count, err := strconv.ParseFloat(number, 64)
	if err != nil {
		return 0, errors.New("invalid duration")
	}
	nanoseconds := count * float64(length)
	if nanoseconds >= math.MaxInt64 {
		return 0, errors.New("duration is too long")
	}
	return time.Duration(nanoseconds), nil
}

// parseWindow reads the window of a feature: "all" or a duration.
func parseWindow(text string) (Window, error) {
	if text == "all" {
		return Window{All: true}, nil
	}
	length, err := ParseDuration(text)
	if err != nil {
		return Window{}, err
	}
	return Window{Length: length}, nil
}
