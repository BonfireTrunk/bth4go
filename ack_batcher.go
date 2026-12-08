package bth

import (
	"context"
	"fmt"
	"sync"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/spi"
)

type pendingAck struct {
	lease   spi.LeaseRef
	woken   chan struct{}
	send    bool
	done    bool
	applied bool
	err     error
}

// ackBatcher coalesces concurrent task acknowledgements into a single ExecutionStore.AckAll call
// with no background goroutine or timer: the first caller sends immediately and callers arriving
// during an in-flight batch wait for the next batch.
type ackBatcher struct {
	store       spi.ExecutionStore
	keep        bool
	keepPayload bool

	mu      sync.Mutex
	waiting []*pendingAck
	sending bool
}

func newAckBatcher(store spi.ExecutionStore, keep, keepPayload bool) *ackBatcher {
	return &ackBatcher{
		store:       store,
		keep:        keep,
		keepPayload: keepPayload,
	}
}

func (b *ackBatcher) ack(ctx context.Context, id int64, revision int) (bool, error) {
	mine := &pendingAck{
		lease: spi.LeaseRef{ID: id, Revision: revision},
		woken: make(chan struct{}, 1),
	}

	b.mu.Lock()
	b.waiting = append(b.waiting, mine)
	if !b.sending {
		b.sending = true
		mine.send = true
	}
	for !mine.done && !mine.send {
		b.mu.Unlock()
		<-mine.woken
		b.mu.Lock()
	}
	if mine.done {
		applied, err := mine.applied, mine.err
		b.mu.Unlock()
		return applied, err
	}
	batch := b.waiting
	b.waiting = nil
	b.mu.Unlock()

	leases := make([]spi.LeaseRef, len(batch))
	for i, p := range batch {
		leases[i] = p.lease
	}

	var applied []bool
	var batchErr error
	var panicked any
	func() {
		defer func() {
			if r := recover(); r != nil {
				panicked = r
				batchErr = btherr.Storef("acknowledgement batch panicked: %v", r)
			}
		}()
		var err error
		applied, err = b.store.AckAll(ctx, leases, b.keep, b.keepPayload)
		if err != nil {
			batchErr = err
		} else if len(applied) != len(batch) {
			batchErr = btherr.Storef("store answered %d acknowledgements for %d", len(applied), len(batch))
		}
	}()

	b.mu.Lock()
	for i, p := range batch {
		p.done = true
		if batchErr != nil {
			p.err = batchErr
		} else {
			p.applied = applied[i]
		}
		if p != mine {
			signalAck(p.woken)
		}
	}
	if len(b.waiting) == 0 {
		b.sending = false
	} else {
		next := b.waiting[0]
		next.send = true
		signalAck(next.woken)
	}
	b.mu.Unlock()

	if panicked != nil {
		panic(fmt.Sprintf("%v", panicked))
	}
	return mine.applied, mine.err
}

func (b *ackBatcher) waitingCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.waiting)
}

func signalAck(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
