//go:build integration

package redis_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go/redis"
	"github.com/BonfireTrunk/bth4go/spi"
	"github.com/BonfireTrunk/bth4go/storetest"
	goredis "github.com/redis/go-redis/v9"
)

func redisIntegrationAddr(t *testing.T) string {
	t.Helper()
	addr := os.Getenv("BTH_REDIS_ADDR")
	if addr == "" {
		t.Skip("BTH_REDIS_ADDR is not set; skipping Redis integration contract tests")
	}
	return addr
}

func newIntegrationRedisClient(t *testing.T, addr string) *goredis.Client {
	t.Helper()
	// Protocol 2 + DisableIdentity + MaxRetries -1 keep proxy command boundaries predictable.
	c := goredis.NewClient(&goredis.Options{
		Addr:            addr,
		Protocol:        2,
		DisableIdentity: true,
		MaxRetries:      -1,
	})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func deleteRedisNamespace(client *goredis.Client, ns string) {
	ctx := context.Background()
	pattern := "{" + ns + "}:*"
	var cursor uint64
	for {
		keys, next, err := client.Scan(ctx, cursor, pattern, 200).Result()
		if err != nil {
			return
		}
		if len(keys) > 0 {
			_ = client.Del(ctx, keys...).Err()
		}
		cursor = next
		if cursor == 0 {
			return
		}
	}
}

func newRedisFaulty(t *testing.T, addr string, namespace string) storetest.Faulty {
	t.Helper()
	plainClient := newIntegrationRedisClient(t, addr)
	t.Cleanup(func() { deleteRedisNamespace(plainClient, namespace) })

	plan := &storetest.FaultPlan{}
	proxy, err := newFaultyRedisProxy(addr, func() faultCut {
		switch plan.Reach() {
		case storetest.CutBefore:
			return cutBefore
		case storetest.CutAfter:
			return cutAfter
		default:
			return cutNone
		}
	})
	if err != nil {
		t.Fatalf("newFaultyRedisProxy: %v", err)
	}
	t.Cleanup(func() { _ = proxy.Close() })

	faultClient := newIntegrationRedisClient(t, proxy.addr())
	plain, err := redis.NewStore(plainClient, namespace)
	if err != nil {
		t.Fatalf("redis.NewStore plain: %v", err)
	}
	faulty, err := redis.NewStore(faultClient, namespace)
	if err != nil {
		t.Fatalf("redis.NewStore faulty: %v", err)
	}
	return storetest.Faulty{
		Store: faulty,
		Plain: plain,
		Plan:  plan,
	}
}

func TestRedisStoreContract(t *testing.T) {
	addr := redisIntegrationAddr(t)
	client := newIntegrationRedisClient(t, addr)
	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("Redis Ping(%s): %v", addr, err)
	}

	storetest.RunStoreContract(t, storetest.StoreContractConfig{
		NewStore: func(t *testing.T, namespace string) spi.FullStore {
			t.Cleanup(func() { deleteRedisNamespace(client, namespace) })
			s, err := redis.NewStore(client, namespace)
			if err != nil {
				t.Fatalf("redis.NewStore(%q): %v", namespace, err)
			}
			return s
		},
		ReleasesKeysOnItsOwn: true,
		CompareSameTimeIDs: func(a, b int64) int {
			return strings.Compare(strconv.FormatInt(a, 10), strconv.FormatInt(b, 10))
		},
		FillRegistry: func(t *testing.T, _ spi.FullStore, namespace string, kind storetest.RegistryKind, lastID int) {
			suffix := "queue"
			if kind == storetest.RegistryType {
				suffix = "type"
			}
			key := fmt.Sprintf("{%s}:seq:%s", namespace, suffix)
			if err := client.Set(context.Background(), key, lastID, 0).Err(); err != nil {
				t.Fatalf("FillRegistry(%s): %v", key, err)
			}
		},
		CorruptStoredValue: func(t *testing.T, namespace string, taskID int64) bool {
			key := fmt.Sprintf("{%s}:t:%d", namespace, taskID)
			if err := client.HSet(context.Background(), key, "hdr", `{"a":null}`).Err(); err != nil {
				t.Fatalf("CorruptStoredValue: %v", err)
			}
			return true
		},
		WriteOtherSchemaVersion: func(t *testing.T, namespace string) bool {
			key := fmt.Sprintf("{%s}:meta", namespace)
			if err := client.HSet(context.Background(), key, "schema", redis.SchemaVersion+1).Err(); err != nil {
				t.Fatalf("WriteOtherSchemaVersion: %v", err)
			}
			return true
		},
		RemoveSchemaVersion: func(t *testing.T, namespace string) bool {
			key := fmt.Sprintf("{%s}:meta", namespace)
			if err := client.HDel(context.Background(), key, "schema").Err(); err != nil {
				t.Fatalf("RemoveSchemaVersion: %v", err)
			}
			return true
		},
	})
}

func TestRedisRunnerContract(t *testing.T) {
	addr := redisIntegrationAddr(t)
	client := newIntegrationRedisClient(t, addr)
	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("Redis Ping(%s): %v", addr, err)
	}

	storetest.RunRunnerContract(t, storetest.RunnerContractConfig{
		NewStore: func(t *testing.T, namespace string) spi.FullStore {
			t.Cleanup(func() { deleteRedisNamespace(client, namespace) })
			s, err := redis.NewStore(client, namespace)
			if err != nil {
				t.Fatalf("redis.NewStore(%q): %v", namespace, err)
			}
			return s
		},
	})
}

func TestRedisFaultContract(t *testing.T) {
	addr := redisIntegrationAddr(t)
	storetest.RunFaultContract(t, storetest.FaultContractConfig{
		NewFaulty: func(t *testing.T, namespace string) storetest.Faulty {
			return newRedisFaulty(t, addr, namespace)
		},
		ReleasesKeysOnItsOwn: true,
	})
}

func TestRedisRunnerFaultContract(t *testing.T) {
	addr := redisIntegrationAddr(t)
	storetest.RunRunnerFaultContract(t, storetest.RunnerFaultContractConfig{
		NewFaulty: func(t *testing.T, namespace string) storetest.Faulty {
			return newRedisFaulty(t, addr, namespace)
		},
	})
}

func TestRedis502Hardening(t *testing.T) {
	addr := redisIntegrationAddr(t)
	client := newIntegrationRedisClient(t, addr)
	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("Redis Ping(%s): %v", addr, err)
	}
	ns := "r502_" + strconv.FormatInt(time.Now().UnixNano(), 10)
	t.Cleanup(func() { deleteRedisNamespace(client, ns) })

	var logBuf bytes.Buffer
	store, err := redis.NewStore(client, ns, redis.WithLogger(slog.New(slog.NewTextHandler(&logBuf, nil))))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	ctx := t.Context()
	if err := store.Init(ctx); err != nil {
		t.Fatalf("Init: %v", err)
	}

	qID, err := store.QueueID(ctx, "general")
	if err != nil {
		t.Fatalf("QueueID: %v", err)
	}
	tID, err := store.TypeID(ctx, "job")
	if err != nil {
		t.Fatalf("TypeID: %v", err)
	}

	// 1. PAUSE_QUEUE script pauses registered queue and ignores unregistered IDs.
	if err := store.PauseQueue(ctx, qID, true); err != nil {
		t.Fatalf("PauseQueue(registered): %v", err)
	}
	if err := store.PauseQueue(ctx, 999, true); err != nil {
		t.Fatalf("PauseQueue(unregistered): %v", err)
	}
	qs, err := store.Queues(ctx)
	if err != nil || len(qs) != 1 || !qs[0].Paused {
		t.Fatalf("Queues = (%+v, %v), want 1 paused queue", qs, err)
	}
	if paused, err := client.SIsMember(ctx, "{"+ns+"}:paused", "999").Result(); err != nil || paused {
		t.Fatalf("unregistered queue 999 should not be added to paused set: paused=%v err=%v", paused, err)
	}

	// 2. TaskByKey returns nil on a non-numeric unique key holder.
	if err := client.Set(ctx, "{"+ns+"}:k:weird-holder", "not-a-task-id", 0).Err(); err != nil {
		t.Fatalf("Set weird-holder: %v", err)
	}
	if rec, err := store.TaskByKey(ctx, "weird-holder"); err != nil || rec != nil {
		t.Fatalf("TaskByKey(weird-holder) = (%v, %v), want (nil, nil)", rec, err)
	}

	// 3. Damaged schedule hash is skipped across DueSchedules, Schedules, UpcomingSchedules, NextFireTimes,
	// while Schedule(id) fails with ErrIllegalState (not ErrStore).
	fire1 := time.Now().UTC().Add(-2 * time.Minute)
	fire2 := time.Now().UTC().Add(-1 * time.Minute)
	expr := "*/5 * * * *"
	for _, item := range []struct {
		id   string
		fire time.Time
	}{{"a-bad", fire1}, {"b-good", fire2}} {
		def := spi.StoredSchedule{
			ScheduleID:     item.id,
			TypeID:         tID,
			PayloadVersion: 1,
			QueueID:        qID,
			Cron:           &expr,
			MaxAttempts:    3,
		}
		if _, err := store.PutSchedule(ctx, def, item.fire, item.fire); err != nil {
			t.Fatalf("PutSchedule(%s): %v", item.id, err)
		}
	}
	if err := client.HSet(ctx, "{"+ns+"}:cron:a-bad", "ty", "CORRUPT-VALUE").Err(); err != nil {
		t.Fatalf("corrupt a-bad: %v", err)
	}
	due, err := store.DueSchedules(ctx, time.Now().UTC(), 1)
	if err != nil || len(due) != 1 || due[0].ScheduleID != "b-good" {
		t.Fatalf("DueSchedules(limit=1) = (%+v, %v), want [b-good]", due, err)
	}
	listed, err := store.Schedules(ctx, nil, 1)
	if err != nil || len(listed) != 1 || listed[0].Definition.ScheduleID != "b-good" {
		t.Fatalf("Schedules(limit=1) = (%+v, %v), want [b-good]", listed, err)
	}
	upcoming, err := store.UpcomingSchedules(ctx, 1)
	if err != nil || len(upcoming) != 1 || upcoming[0].Definition.ScheduleID != "b-good" {
		t.Fatalf("UpcomingSchedules(limit=1) = (%+v, %v), want [b-good]", upcoming, err)
	}
	nft, err := store.NextFireTimes(ctx)
	if err != nil || len(nft) != 1 || nft["b-good"].IsZero() {
		t.Fatalf("NextFireTimes = (%+v, %v), want only b-good", nft, err)
	}
	if _, err := store.Schedule(ctx, "a-bad"); !errors.Is(err, spi.ErrIllegalState) || errors.Is(err, spi.ErrStore) || strings.Contains(err.Error(), "CORRUPT-VALUE") {
		t.Fatalf("Schedule(a-bad) err = %v, want ErrIllegalState without corrupt value", err)
	}

	// 4. Damaged runner hash is skipped by Runners().
	r1, err := store.AllocateRunnerID(ctx, "r1", map[int]struct{}{qID: {}}, map[int]struct{}{tID: {}})
	if err != nil {
		t.Fatalf("AllocateRunnerID r1: %v", err)
	}
	r2, err := store.AllocateRunnerID(ctx, "r2", map[int]struct{}{qID: {}}, map[int]struct{}{tID: {}})
	if err != nil {
		t.Fatalf("AllocateRunnerID r2: %v", err)
	}
	if err := client.HSet(ctx, fmt.Sprintf("{%s}:w:%d", ns, r1), "started", "broken").Err(); err != nil {
		t.Fatalf("corrupt runner %d: %v", r1, err)
	}
	runners, err := store.Runners(ctx)
	if err != nil || len(runners) != 1 || runners[0].ID != r2 {
		t.Fatalf("Runners = (%+v, %v), want only runner %d", runners, err, r2)
	}
}
