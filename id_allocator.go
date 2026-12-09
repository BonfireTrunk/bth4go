package bth

import (
	"context"
	"math"
	"math/rand/v2"
	"sync"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/spi"
)

// idAllocator hands out task IDs from contiguous blocks reserved from the store.
type idAllocator struct {
	store     spi.TaskStore
	blockSize int
	mu        sync.Mutex
	next      int64
	end       int64
}

func newIDAllocator(store spi.TaskStore, blockSize int) *idAllocator {
	if blockSize < 1 {
		blockSize = 1
	}
	return &idAllocator{
		store:     store,
		blockSize: blockSize,
	}
}

// firstRevision returns a random initial revision in [0, 2^30) so a reused task ID after
// purge virtually never collides with a stale lease revision while leaving room to increment.
func firstRevision() int {
	return rand.IntN(1 << 30)
}

func (a *idAllocator) nextID(ctx context.Context) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.next >= a.end {
		if err := a.reserveLocked(ctx, a.blockSize); err != nil {
			return 0, err
		}
	}
	id := a.next
	a.next++
	return id, nil
}

func (a *idAllocator) nextIDs(ctx context.Context, count int) (int64, error) {
	if count < 1 {
		return 0, btherr.Validation("count must be positive")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.end-a.next < int64(count) {
		size := max(count, a.blockSize)
		if err := a.reserveLocked(ctx, size); err != nil {
			return 0, err
		}
	}
	first := a.next
	a.next += int64(count)
	return first, nil
}

// abandonBlock discards unused IDs from the current block so collision recovery fetches a fresh block.
func (a *idAllocator) abandonBlock() {
	a.mu.Lock()
	a.next = a.end
	a.mu.Unlock()
}

// knownEnd returns the exclusive upper bound of the last block reserved by this allocator.
func (a *idAllocator) knownEnd() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.end
}

func (a *idAllocator) reserveLocked(ctx context.Context, size int) error {
	first, err := a.store.AllocateIDs(ctx, size)
	if err != nil {
		return err
	}
	if first > math.MaxInt64-int64(size) {
		return btherr.Store("task id sequence overflowed int64")
	}
	a.next = first
	a.end = first + int64(size)
	return nil
}
