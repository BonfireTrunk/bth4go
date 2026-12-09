package storedtext

import (
	"strings"
	"unicode"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
)

const (
	nulChar         = '\x00'
	replacementChar = "\uFFFD"
)

// Storable reports whether text contains no U+0000 code point (which PostgreSQL cannot store).
func Storable(text string) bool {
	return !strings.ContainsRune(text, nulChar)
}

// Require returns a validation error when text contains U+0000.
func Require(field, text string) error {
	if !Storable(text) {
		return btherr.Validation(field + " contains U+0000")
	}
	return nil
}

// RequirePtr returns a validation error when text is non-nil and contains U+0000.
func RequirePtr(field string, text *string) error {
	if text == nil {
		return nil
	}
	return Require(field, *text)
}

// Clean replaces every U+0000 with U+FFFD so processor output is never lost on persistence.
func Clean(text string) string {
	if Storable(text) {
		return text
	}
	return strings.ReplaceAll(text, "\x00", replacementChar)
}

// IsBlank reports whether s is empty or consists solely of Unicode whitespace.
func IsBlank(s string) bool {
	for _, r := range s {
		if !unicode.IsSpace(r) {
			return false
		}
	}
	return true
}

// UTF16Len returns the number of UTF-16 code units in s, matching Java String.length().
func UTF16Len(s string) int {
	n := 0
	for _, r := range s {
		if r > 0xFFFF {
			n += 2
		} else {
			n++
		}
	}
	return n
}
