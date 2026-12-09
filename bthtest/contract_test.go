package bthtest_test

import (
	"sync"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go/bthtest"
	"github.com/BonfireTrunk/bth4go/spi"
	"github.com/BonfireTrunk/bth4go/storetest"
)

func TestInMemoryStoreContract(t *testing.T) {
	clk := bthtest.NewMutableClock(time.Time{})
	var mu sync.Mutex
	stores := make(map[string]*bthtest.InMemoryStore)

	lookup := func(ns string) *bthtest.InMemoryStore {
		mu.Lock()
		defer mu.Unlock()
		return stores[ns]
	}

	storetest.RunStoreContract(t, storetest.StoreContractConfig{
		NewStore: func(t *testing.T, namespace string) spi.FullStore {
			s := bthtest.NewInMemoryStore(
				bthtest.WithClock(clk),
				bthtest.WithRegistryBound(50),
			)
			mu.Lock()
			stores[namespace] = s
			mu.Unlock()
			t.Cleanup(func() {
				mu.Lock()
				delete(stores, namespace)
				mu.Unlock()
			})
			return s
		},
		Clock:         clk,
		Advance:       clk.Advance,
		RegistryBound: 50,
		FillRegistry: func(t *testing.T, _ spi.FullStore, namespace string, kind storetest.RegistryKind, lastID int) {
			s := lookup(namespace)
			if s == nil {
				t.Fatalf("missing store for namespace %q", namespace)
			}
			if kind == storetest.RegistryQueue {
				s.FillRegistry(lastID+1, 0)
			} else {
				s.FillRegistry(0, lastID+1)
			}
		},
		CorruptStoredValue: func(t *testing.T, namespace string, taskID int64) bool {
			s := lookup(namespace)
			return s != nil && s.CorruptTask(taskID)
		},
		WriteOtherSchemaVersion: func(t *testing.T, namespace string) bool {
			s := lookup(namespace)
			if s == nil {
				return false
			}
			s.WriteSchemaVersion(s.Info().SchemaVersion + 1)
			return true
		},
		RemoveSchemaVersion: func(t *testing.T, namespace string) bool {
			s := lookup(namespace)
			if s == nil {
				return false
			}
			s.RemoveSchemaVersion()
			return true
		},
	})
}

func TestInMemoryRunnerContract(t *testing.T) {
	storetest.RunRunnerContract(t, storetest.RunnerContractConfig{
		NewStore: func(t *testing.T, _ string) spi.FullStore {
			return bthtest.NewInMemoryStore()
		},
	})
}

func TestInMemoryFaultContract(t *testing.T) {
	clk := bthtest.NewMutableClock(time.Time{})
	storetest.RunFaultContract(t, storetest.FaultContractConfig{
		NewFaulty: func(t *testing.T, _ string) storetest.Faulty {
			plain := bthtest.NewInMemoryStore(bthtest.WithClock(clk))
			plan := &storetest.FaultPlan{}
			return storetest.Faulty{
				Store: storetest.NewFaultyStore(plain, plan),
				Plain: plain,
				Plan:  plan,
			}
		},
		Clock:   clk.Now,
		Advance: clk.Advance,
	})
}

func TestInMemoryRunnerFaultContract(t *testing.T) {
	storetest.RunRunnerFaultContract(t, storetest.RunnerFaultContractConfig{
		NewFaulty: func(t *testing.T, _ string) storetest.Faulty {
			plain := bthtest.NewInMemoryStore()
			plan := &storetest.FaultPlan{}
			return storetest.Faulty{
				Store: storetest.NewFaultyStore(plain, plan),
				Plain: plain,
				Plan:  plan,
			}
		},
	})
}
