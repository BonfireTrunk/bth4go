package bth

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

type fakeAckStore struct {
	spi.ExecutionStore
	ackAllFn func(ctx context.Context, leases []spi.LeaseRef, keep, keepPayload bool) ([]bool, error)
}

func (f *fakeAckStore) AckAll(ctx context.Context, leases []spi.LeaseRef, keep, keepPayload bool) ([]bool, error) {
	return f.ackAllFn(ctx, leases, keep, keepPayload)
}

func TestAckBatcherSingleImmediate(t *testing.T) {
	t.Parallel()

	var calls atomic.Int32
	store := &fakeAckStore{
		ackAllFn: func(_ context.Context, leases []spi.LeaseRef, keep, keepPayload bool) ([]bool, error) {
			calls.Add(1)
			if !keep || keepPayload {
				t.Fatalf("unexpected flags keep=%v keepPayload=%v", keep, keepPayload)
			}
			if len(leases) != 1 || leases[0].ID != 7 || leases[0].Revision != 3 {
				t.Fatalf("unexpected leases: %+v", leases)
			}
			return []bool{true}, nil
		},
	}
	b := newAckBatcher(store, true, false)
	ok, err := b.ack(context.Background(), 7, 3)
	if err != nil || !ok {
		t.Fatalf("ack=(%v, %v), want (true, nil)", ok, err)
	}
	if calls.Load() != 1 {
		t.Fatalf("calls=%d, want 1", calls.Load())
	}
}

func TestAckBatcherCoalescesConcurrentAcks(t *testing.T) {
	t.Parallel()

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})

	var mu sync.Mutex
	var batchSizes []int

	store := &fakeAckStore{
		ackAllFn: func(_ context.Context, leases []spi.LeaseRef, _, _ bool) ([]bool, error) {
			mu.Lock()
			batchSizes = append(batchSizes, len(leases))
			callNum := len(batchSizes)
			mu.Unlock()

			if callNum == 1 {
				close(firstStarted)
				<-releaseFirst
			}
			res := make([]bool, len(leases))
			for i, l := range leases {
				res[i] = l.ID%2 == 0
			}
			return res, nil
		},
	}
	b := newAckBatcher(store, true, false)

	var wg sync.WaitGroup
	wg.Go(func() {
		ok, err := b.ack(context.Background(), 2, 1)
		if err != nil || !ok {
			t.Errorf("first ack=(%v, %v), want (true, nil)", ok, err)
		}
	})
	<-firstStarted

	// Queue 4 waiters while the first batch is in flight.
	for id := int64(3); id <= 6; id++ {
		wg.Add(1)
		go func(taskID int64) {
			defer wg.Done()
			ok, err := b.ack(context.Background(), taskID, 1)
			want := taskID%2 == 0
			if err != nil || ok != want {
				t.Errorf("ack(%d)=(%v, %v), want (%v, nil)", taskID, ok, err, want)
			}
		}(id)
	}

	deadline := time.Now().Add(time.Second)
	for b.waitingCount() < 4 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if b.waitingCount() != 4 {
		t.Fatalf("waitingCount=%d, want 4", b.waitingCount())
	}
	close(releaseFirst)
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(batchSizes) != 2 || batchSizes[0] != 1 || batchSizes[1] != 4 {
		t.Fatalf("batchSizes=%v, want [1 4]", batchSizes)
	}
}

func TestAckBatcherPropagatesErrorAndLengthMismatch(t *testing.T) {
	t.Parallel()

	boom := errors.New("store down")
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var call atomic.Int32

	store := &fakeAckStore{
		ackAllFn: func(_ context.Context, leases []spi.LeaseRef, _, _ bool) ([]bool, error) {
			n := call.Add(1)
			if n == 1 {
				close(firstStarted)
				<-releaseFirst
				return []bool{true}, nil
			}
			return nil, boom
		},
	}
	b := newAckBatcher(store, true, false)

	var wg sync.WaitGroup
	wg.Go(func() {
		_, _ = b.ack(context.Background(), 1, 1)
	})
	<-firstStarted

	errs := make(chan error, 3)
	for id := int64(2); id <= 4; id++ {
		wg.Add(1)
		go func(taskID int64) {
			defer wg.Done()
			_, err := b.ack(context.Background(), taskID, 1)
			errs <- err
		}(id)
	}
	deadline := time.Now().Add(time.Second)
	for b.waitingCount() < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(releaseFirst)
	wg.Wait()
	close(errs)

	for err := range errs {
		if !errors.Is(err, boom) {
			t.Fatalf("expected boom error, got %v", err)
		}
	}

	mismatchStore := &fakeAckStore{
		ackAllFn: func(_ context.Context, _ []spi.LeaseRef, _, _ bool) ([]bool, error) {
			return []bool{}, nil
		},
	}
	mb := newAckBatcher(mismatchStore, true, false)
	if _, err := mb.ack(context.Background(), 1, 1); !errors.Is(err, ErrStore) {
		t.Fatalf("expected StoreError on length mismatch, got %v", err)
	}
}
