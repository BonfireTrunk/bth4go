package bth

import (
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
	"sync/atomic"
)

const maxOutageCauses = 64

// outageLog deduplicates repeated consecutive store failures from a service loop and emits
// one recovery INFO line when the store answers again.
type outageLog struct {
	logger   *slog.Logger
	loop     string
	nanoTime func() int64

	failures atomic.Int64

	mu                sync.Mutex
	kind              reflect.Type
	rootKind          reflect.Type
	firstFailureNanos int64
}

func newOutageLog(logger *slog.Logger, loop string, nanoTime func() int64) *outageLog {
	if logger == nil {
		logger = slog.Default()
	}
	if nanoTime == nil {
		nanoTime = monotonicNanos
	}
	return &outageLog{
		logger:   logger,
		loop:     loop,
		nanoTime: nanoTime,
	}
}

func (o *outageLog) failed(err error, msg string, attrs ...any) {
	if err == nil {
		return
	}
	k := reflect.TypeOf(err)
	root := rootErrorType(err)

	o.mu.Lock()
	count := o.failures.Load() + 1
	repeat := count > 1 && o.kind == k && o.rootKind == root
	if count == 1 {
		o.firstFailureNanos = o.nanoTime()
	}
	o.kind = k
	o.rootKind = root
	o.failures.Store(count)
	o.mu.Unlock()

	if repeat {
		full := make([]any, 0, len(attrs)+6)
		full = append(full, attrs...)
		full = append(full, "failures_in_a_row", count, "error_type", errorTypeName(err), "error", err.Error())
		o.logger.Error(msg, full...)
		return
	}
	full := make([]any, 0, len(attrs)+2)
	full = append(full, attrs...)
	full = append(full, "err", err)
	o.logger.Error(msg, full...)
}

func (o *outageLog) succeeded() {
	if o.failures.Load() == 0 {
		return
	}
	o.mu.Lock()
	count := o.failures.Load()
	if count == 0 {
		o.mu.Unlock()
		return
	}
	tenths := max(int64(0), (o.nanoTime()-o.firstFailureNanos)/100_000_000)
	o.failures.Store(0)
	o.kind = nil
	o.rootKind = nil
	o.mu.Unlock()

	o.logger.Info(
		fmt.Sprintf("%s: the store answers again after %d failed attempts over %d.%d seconds",
			o.loop, count, tenths/10, tenths%10),
	)
}

func rootErrorType(err error) reflect.Type {
	cur := err
	for range maxOutageCauses {
		next := unwrapSingle(cur)
		if next == nil {
			break
		}
		cur = next
	}
	return reflect.TypeOf(cur)
}

func unwrapSingle(err error) error {
	if u := errors.Unwrap(err); u != nil {
		return u
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		for _, sub := range multi.Unwrap() {
			if sub != nil {
				return sub
			}
		}
	}
	return nil
}
