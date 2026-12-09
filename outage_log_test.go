package bth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

type capturedRecord struct {
	level slog.Level
	msg   string
	attrs map[string]any
}

type memoryLogHandler struct {
	mu      sync.Mutex
	records []capturedRecord
}

func (h *memoryLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *memoryLogHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any)
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, capturedRecord{level: r.Level, msg: r.Message, attrs: attrs})
	h.mu.Unlock()
	return nil
}

func (h *memoryLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *memoryLogHandler) WithGroup(string) slog.Handler      { return h }

type customOutageErr struct{ msg string }

func (e *customOutageErr) Error() string { return e.msg }

func TestOutageLogDeduplicationAndRecovery(t *testing.T) {
	t.Parallel()

	handler := &memoryLogHandler{}
	logger := slog.New(handler)
	now := int64(10 * time.Second)
	ol := newOutageLog(logger, "Task processor", func() int64 { return now })

	// Succeeded before any failure logs nothing.
	ol.succeeded()
	if len(handler.records) != 0 {
		t.Fatalf("expected 0 records, got %d", len(handler.records))
	}

	// First failure logs full err attr.
	ol.failed(errors.New("conn refused 1"), "claim failed")
	if len(handler.records) != 1 {
		t.Fatalf("expected 1 record, got %d", len(handler.records))
	}
	if _, hasErr := handler.records[0].attrs["err"]; !hasErr {
		t.Fatalf("first failure should log full err attr: %+v", handler.records[0].attrs)
	}

	// Second failure of same kind deduplicates with failures_in_a_row=2.
	now += int64(1200 * time.Millisecond)
	ol.failed(errors.New("conn refused 2"), "claim failed")
	if len(handler.records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(handler.records))
	}
	if handler.records[1].attrs["failures_in_a_row"] != int64(2) {
		t.Fatalf("expected failures_in_a_row=2, got %+v", handler.records[1].attrs)
	}

	// Different error kind logs full err again.
	now += int64(500 * time.Millisecond)
	ol.failed(&customOutageErr{msg: "timeout"}, "claim failed")
	if len(handler.records) != 3 {
		t.Fatalf("expected 3 records, got %d", len(handler.records))
	}
	if _, hasErr := handler.records[2].attrs["err"]; !hasErr {
		t.Fatalf("different kind should log full err attr: %+v", handler.records[2].attrs)
	}

	// Recovery logs one INFO line with 3 attempts over 2.5 seconds.
	now += int64(800 * time.Millisecond)
	ol.succeeded()
	if len(handler.records) != 4 {
		t.Fatalf("expected 4 records, got %d", len(handler.records))
	}
	rec := handler.records[3]
	if rec.level != slog.LevelInfo {
		t.Fatalf("recovery level=%v, want INFO", rec.level)
	}
	if !strings.Contains(rec.msg, "Task processor") || !strings.Contains(rec.msg, "3 failed attempts") || !strings.Contains(rec.msg, "2.5 seconds") {
		t.Fatalf("unexpected recovery msg: %q", rec.msg)
	}

	// Wrapped errors inspect root cause type.
	ol.failed(fmt.Errorf("wrap: %w", &customOutageErr{msg: "root"}), "op failed")
	ol.failed(fmt.Errorf("wrap2: %w", &customOutageErr{msg: "root2"}), "op failed")
	if handler.records[5].attrs["failures_in_a_row"] != int64(2) {
		t.Fatalf("expected wrapped same-root error to deduplicate: %+v", handler.records[5].attrs)
	}
}
