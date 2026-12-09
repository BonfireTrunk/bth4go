package spi

import (
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/storedtext"
)

// RequireCount returns a validation error when count is below 1.
func RequireCount(count int) error {
	if count < 1 {
		return btherr.Validationf("count must be positive: %d", count)
	}
	return nil
}

// RequireLimit returns a validation error when limit is below 1.
func RequireLimit(limit int) error {
	if limit < 1 {
		return btherr.Validationf("limit must be positive: %d", limit)
	}
	return nil
}

// RequireName returns a validation error when a queue or type name is blank.
func RequireName(kind, name string) error {
	if storedtext.IsBlank(name) {
		return btherr.Validation(kind + " name is required")
	}
	return nil
}

// RequireKey returns a validation error when uniqueKey is non-nil and empty.
func RequireKey(uniqueKey *string) error {
	if uniqueKey != nil && *uniqueKey == "" {
		return btherr.Validation("unique key is empty")
	}
	return nil
}

// RequireDue returns a validation error when due is nil or zero.
func RequireDue(due *time.Time) error {
	if due == nil || due.IsZero() {
		return btherr.Validation("due is required")
	}
	return nil
}

// RequireTerminal returns a validation error when state is not a terminal task state.
func RequireTerminal(state TaskState) error {
	if !state.IsTerminal() {
		return btherr.Validationf("only terminal states are purged: %s", state)
	}
	return nil
}
