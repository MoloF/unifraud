package exprx

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/expr-lang/expr"

	"github.com/MoloF/unifraud/internal/event"
)

// functions returns the functions the config adds to the language, and date
// and timezone, which take the place of the ones the language has. The set
// is closed: a new function is a change of the spec and of this file.
//
// The types give the type check the number of arguments and the type of the
// result. The arguments are any: they come from the data of a record or an
// event, and their check belongs to the evaluation.
//
// No function quotes its argument in an error: the argument is a value of a
// record or an event.
func functions() []expr.Option {
	return []expr.Option{
		expr.Function("num", num, new(func(any) any)),
		expr.Function("str", str, new(func(any) any)),
		expr.Function("unix", unix, new(func(any) any)),
		expr.Function("coalesce", coalesce, new(func(...any) any)),
		expr.Function("hash", hash, new(func(any) any)),
		expr.Function("div", div, new(func(any, any) float64)),
		expr.Function("log1p", log1p, new(func(any) float64)),
		expr.Function("sqrt", sqrt, new(func(any) float64)),
		// The error of a call that fits no form is the error of the last
		// form, so the form most calls have stands last.
		expr.Function("date", date,
			new(func(string, string, string) time.Time),
			new(func(string, string) time.Time),
			new(func(string) time.Time)),
		expr.Function("timezone", timezone, new(func(string) *time.Location)),
	}
}

// num returns a number: a number as it is, a string that is a decimal number
// from the first character to the last as that number, nil as nil.
func num(args ...any) (any, error) {
	switch v := args[0].(type) {
	case nil:
		return nil, nil
	case string:
		return parseDecimal(v)
	}
	if _, ok := ToFloat(args[0]); ok {
		return args[0], nil
	}
	return nil, fmt.Errorf("num: a value of type %T is not a number", args[0])
}

// parseDecimal reads an optional sign, digits, an optional fraction after a
// point and an optional exponent, with spaces around dropped. strconv alone
// would also take "inf", "nan", hexadecimal and underscores.
func parseDecimal(s string) (any, error) {
	s = strings.TrimSpace(s)
	whole, ok := decimalForm(s)
	if !ok {
		return nil, errors.New("num: the string is not a decimal number")
	}
	if whole {
		// A whole number that fits stays an integer and keeps every digit.
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			return n, nil
		}
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return nil, errors.New("num: the number is out of range")
	}
	return f, nil
}

// decimalForm reports whether s is a decimal number and whether it is written
// as a whole one: without a fraction and an exponent.
func decimalForm(s string) (whole bool, ok bool) {
	i := 0
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		i++
	}
	start := i
	for i < len(s) && isDigit(s[i]) {
		i++
	}
	if i == start {
		return false, false
	}
	whole = true
	if i < len(s) && s[i] == '.' {
		whole = false
		i++
		start = i
		for i < len(s) && isDigit(s[i]) {
			i++
		}
		if i == start {
			return false, false
		}
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		whole = false
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		start = i
		for i < len(s) && isDigit(s[i]) {
			i++
		}
		if i == start {
			return false, false
		}
	}
	return whole, i == len(s)
}

func isDigit(c byte) bool {
	return c >= '0' && c <= '9'
}

// str returns a string: a string as it is, a whole number without a fraction
// and an exponent, another number in its shortest decimal form, a boolean as
// true or false, nil as nil.
func str(args ...any) (any, error) {
	if args[0] == nil {
		return nil, nil
	}
	s, ok := ScalarText(args[0])
	if !ok {
		return nil, fmt.Errorf("str: a value of type %T has no string form", args[0])
	}
	return s, nil
}

// ScalarText returns the string form of a scalar, the one str() gives, and
// false for nil, a list and an object, which have none.
func ScalarText(value any) (string, bool) {
	switch v := value.(type) {
	case string:
		return v, true
	case bool:
		return strconv.FormatBool(v), true
	case int64:
		return strconv.FormatInt(v, 10), true
	case int, int8, int16, int32, uint, uint8, uint16, uint32, uint64:
		return fmt.Sprintf("%d", v), true
	case float32:
		return strconv.FormatFloat(float64(v), 'f', -1, 32), true
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), true
	}
	return "", false
}

// unix returns Unix seconds with a fraction from a time value in any form the
// time of an event is read from; nil gives nil.
func unix(args ...any) (any, error) {
	if args[0] == nil {
		return nil, nil
	}
	t, err := event.ParseTime(args[0])
	if err != nil {
		return nil, fmt.Errorf("unix: %w", err)
	}
	return unixSeconds(t), nil
}

// coalesce returns the first argument that is neither nil nor an empty
// string, and nil when there is none.
func coalesce(args ...any) (any, error) {
	for _, arg := range args {
		if arg == nil || arg == "" {
			continue
		}
		return arg, nil
	}
	return nil, nil
}

// hash returns the first 8 bytes of SHA-256 of str(x) as 16 lower-case
// hexadecimal digits. nil and an empty string give nil, not the hash of
// nothing: otherwise every entity without the value would share one link.
func hash(args ...any) (any, error) {
	if args[0] == nil {
		return nil, nil
	}
	s, ok := ScalarText(args[0])
	if !ok {
		return nil, fmt.Errorf("hash: a value of type %T has no string form", args[0])
	}
	if s == "" {
		return nil, nil
	}
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:8]), nil
}

// div returns a / b, and 0 when b is zero.
func div(args ...any) (any, error) {
	a, ok := ToFloat(args[0])
	if !ok {
		return nil, fmt.Errorf("div: a value of type %T is not a number", args[0])
	}
	b, ok := ToFloat(args[1])
	if !ok {
		return nil, fmt.Errorf("div: a value of type %T is not a number", args[1])
	}
	if b == 0 {
		return 0.0, nil
	}
	return a / b, nil
}

// log1p returns sign(x) * ln(1 + |x|).
func log1p(args ...any) (any, error) {
	x, ok := ToFloat(args[0])
	if !ok {
		return nil, fmt.Errorf("log1p: a value of type %T is not a number", args[0])
	}
	return math.Copysign(math.Log1p(math.Abs(x)), x), nil
}

// sqrt returns the square root; of a negative number it is NaN.
func sqrt(args ...any) (any, error) {
	x, ok := ToFloat(args[0])
	if !ok {
		return nil, fmt.Errorf("sqrt: a value of type %T is not a number", args[0])
	}
	return math.Sqrt(x), nil
}

// ToFloat reads a number of any Go kind as float64, and gives false for a
// value that is not a number: a string is not read as one.
func ToFloat(value any) (float64, bool) {
	switch v := value.(type) {
	case float64:
		return v, true
	case float32:
		return float64(v), true
	case int:
		return float64(v), true
	case int8:
		return float64(v), true
	case int16:
		return float64(v), true
	case int32:
		return float64(v), true
	case int64:
		return float64(v), true
	case uint:
		return float64(v), true
	case uint8:
		return float64(v), true
	case uint16:
		return float64(v), true
	case uint32:
		return float64(v), true
	case uint64:
		return float64(v), true
	}
	return 0, false
}
