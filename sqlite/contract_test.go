package sqlite_test

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go/bthtest"
	"github.com/BonfireTrunk/bth4go/spi"
	"github.com/BonfireTrunk/bth4go/sqlite"
	"github.com/BonfireTrunk/bth4go/storetest"
)

// sqlitePlanAdapter bridges sqlite_test.FaultPlan (used by NewFaultConnector) to storetest.FaultController.
type sqlitePlanAdapter struct {
	plan *FaultPlan
}

func (a *sqlitePlanAdapter) Count() { a.plan.Count() }

func (a *sqlitePlanAdapter) CutAt(point int, cut storetest.FaultCut) {
	var c FaultCut
	switch cut {
	case storetest.CutBefore:
		c = CutBefore
	case storetest.CutAfter:
		c = CutAfter
	default:
		c = CutNone
	}
	a.plan.CutAt(point, c)
}

func (a *sqlitePlanAdapter) FailRandomly(seed uint64, probability float64, maxFaults int) {
	a.plan.FailRandomly(seed, probability, maxFaults)
}

func (a *sqlitePlanAdapter) Down()        { a.plan.Down() }
func (a *sqlitePlanAdapter) Disarm()      { a.plan.Disarm() }
func (a *sqlitePlanAdapter) Reached() int { return a.plan.Reached() }
func (a *sqlitePlanAdapter) Fired() bool  { return a.plan.Fired() }
func (a *sqlitePlanAdapter) Faults() int  { return a.plan.Faults() }

func TestSQLiteStoreContract(t *testing.T) {
	clk := bthtest.NewMutableClock(time.Time{})
	var mu sync.Mutex
	dbs := make(map[string]*sql.DB)

	lookupDB := func(ns string) *sql.DB {
		mu.Lock()
		defer mu.Unlock()
		return dbs[ns]
	}

	storetest.RunStoreContract(t, storetest.StoreContractConfig{
		NewStore: func(t *testing.T, namespace string) spi.FullStore {
			path := filepath.Join(t.TempDir(), namespace+".db")
			db := openWALDB(t, path)
			mu.Lock()
			dbs[namespace] = db
			mu.Unlock()
			t.Cleanup(func() {
				mu.Lock()
				delete(dbs, namespace)
				mu.Unlock()
			})
			return mustNewStore(t, db, namespace, sqlite.WithClock(clk))
		},
		Clock:   clk,
		Advance: clk.Advance,
		FillRegistry: func(t *testing.T, _ spi.FullStore, namespace string, kind storetest.RegistryKind, lastID int) {
			db := lookupDB(namespace)
			key := "next_queue_id"
			if kind == storetest.RegistryType {
				key = "next_type_id"
			}
			_, err := db.ExecContext(t.Context(),
				fmt.Sprintf("UPDATE %s_meta SET value = ? WHERE key = ?", namespace),
				fmt.Sprintf("%d", lastID+1), key)
			if err != nil {
				t.Fatalf("FillRegistry(%s): %v", key, err)
			}
		},
		CorruptStoredValue: func(t *testing.T, namespace string, taskID int64) bool {
			db := lookupDB(namespace)
			res, err := db.ExecContext(t.Context(),
				fmt.Sprintf("UPDATE %s_task SET headers = ? WHERE id = ?", namespace),
				`{"a":null}`, taskID)
			if err != nil {
				t.Fatalf("CorruptStoredValue: %v", err)
			}
			n, _ := res.RowsAffected()
			return n > 0
		},
		WriteOtherSchemaVersion: func(t *testing.T, namespace string) bool {
			db := lookupDB(namespace)
			_, err := db.ExecContext(t.Context(),
				fmt.Sprintf("UPDATE %s_meta SET value = ? WHERE key = 'schema_version'", namespace),
				fmt.Sprintf("%d", sqlite.SchemaVersion+1))
			if err != nil {
				t.Fatalf("WriteOtherSchemaVersion: %v", err)
			}
			return true
		},
		RemoveSchemaVersion: func(t *testing.T, namespace string) bool {
			db := lookupDB(namespace)
			_, err := db.ExecContext(t.Context(), fmt.Sprintf("DROP TABLE %s_meta", namespace))
			if err != nil {
				t.Fatalf("RemoveSchemaVersion: %v", err)
			}
			return true
		},
	})
}

func TestSQLiteRunnerContract(t *testing.T) {
	storetest.RunRunnerContract(t, storetest.RunnerContractConfig{
		NewStore: func(t *testing.T, namespace string) spi.FullStore {
			path := filepath.Join(t.TempDir(), namespace+".db")
			db := openWALDB(t, path)
			return mustNewStore(t, db, namespace)
		},
	})
}

func TestSQLiteFaultContract(t *testing.T) {
	clk := bthtest.NewMutableClock(time.Time{})
	storetest.RunFaultContract(t, storetest.FaultContractConfig{
		NewFaulty: func(t *testing.T, namespace string) storetest.Faulty {
			path := filepath.Join(t.TempDir(), namespace+".db")
			dbDSN := dsn(path, "_pragma=busy_timeout(5000)", "_pragma=journal_mode(WAL)")
			plainDB := openWALDB(t, path)

			plan := &FaultPlan{}
			faultDB := sql.OpenDB(NewFaultConnector(dbDSN, plan))
			t.Cleanup(func() { _ = faultDB.Close() })

			plain := mustNewStore(t, plainDB, namespace, sqlite.WithClock(clk))
			faultStore := mustNewStore(t, faultDB, namespace, sqlite.WithClock(clk))
			return storetest.Faulty{
				Store: faultStore,
				Plain: plain,
				Plan:  &sqlitePlanAdapter{plan: plan},
			}
		},
		Clock:   clk.Now,
		Advance: clk.Advance,
	})
}

func TestSQLiteRunnerFaultContract(t *testing.T) {
	t.Run("DriverCuts", func(t *testing.T) {
		storetest.RunRunnerFaultContract(t, storetest.RunnerFaultContractConfig{
			NewFaulty: func(t *testing.T, namespace string) storetest.Faulty {
				path := filepath.Join(t.TempDir(), namespace+".db")
				dbDSN := dsn(path, "_pragma=busy_timeout(5000)", "_pragma=journal_mode(WAL)")
				plainDB := openWALDB(t, path)

				plan := &FaultPlan{}
				faultDB := sql.OpenDB(NewFaultConnector(dbDSN, plan))
				t.Cleanup(func() { _ = faultDB.Close() })

				return storetest.Faulty{
					Store: mustNewStore(t, faultDB, namespace),
					Plain: mustNewStore(t, plainDB, namespace),
					Plan:  &sqlitePlanAdapter{plan: plan},
				}
			},
		})
	})

	t.Run("StoreWrapperCuts", func(t *testing.T) {
		storetest.RunRunnerFaultContract(t, storetest.RunnerFaultContractConfig{
			NewFaulty: func(t *testing.T, namespace string) storetest.Faulty {
				path := filepath.Join(t.TempDir(), namespace+".db")
				plain := mustNewStore(t, openWALDB(t, path), namespace)
				plan := &storetest.FaultPlan{}
				return storetest.Faulty{
					Store: storetest.NewFaultyStore(plain, plan),
					Plain: plain,
					Plan:  plan,
				}
			},
		})
	})
}
