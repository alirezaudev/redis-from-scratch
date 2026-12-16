package main

import (
	"math"
	"strconv"
)

// bulkArgsToStrings converts RESP bulk argv[from:] to strings (command handlers).
func bulkArgsToStrings(argv [][]byte, from int) []string {
	out := make([]string, len(argv)-from)
	for i, b := range argv[from:] {
		out[i] = string(b)
	}
	return out
}

// parseInt parses a decimal integer from bare argument bytes (no protocol
// framing — compare readDigits, which requires a CRLF tail). A leading '-'
// is allowed. ok is false on empty input, non-digit characters, or values
// that do not fit in int64.
func parseInt(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}

	neg := b[0] == '-'
	if neg {
		b = b[1:]
		if len(b) == 0 {
			return 0, false
		}
	}

	var n int64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}

		d := int64(c - '0')
		if n > (math.MaxInt64-d)/10 {
			return 0, false
		}
		n = n*10 + d
	}

	if neg {
		return -n, true
	}
	return n, true
}

// parseFloatSec parses a timeout in seconds (BLPOP). ok is false on empty or invalid input or negative values.
func parseFloatSec(b []byte) (float64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	n, err := strconv.ParseFloat(string(b), 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}
