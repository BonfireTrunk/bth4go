package redis_test

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bthredis "github.com/BonfireTrunk/bth4go/redis"
	"github.com/BonfireTrunk/bth4go/spi"
	goredis "github.com/redis/go-redis/v9"
)

const (
	testAt         int64 = 1_800_000_000_000
	testLeaseUntil int64 = testAt + 30_000
	testRunner     int   = 7
)

func TestKeysEveryKeyCarriesNamespaceAsHashTag(t *testing.T) {
	t.Parallel()

	k := bthredis.NewExportedKeys("NS")
	all := []string{
		k.Prefix(),
		k.Meta(),
		k.SeqID(),
		k.SeqRunner(),
		k.Leased(),
		k.Cron(),
		k.CronRevision(),
		k.Task(1),
		k.Data(1),
		k.Steps(1),
		k.Failures(1),
		k.Queue(2, 3),
		k.QueueAll(2),
		k.Scheduled(2),
		k.Index(3, 2),
		k.ActiveTypes(2),
		k.TypeSet("d"),
		k.UniqueKey("k"),
		k.Runner(4),
		k.CronDefinition("s"),
		k.Registry("queue"),
	}
	for _, key := range all {
		if !strings.HasPrefix(key, "{NS}:") {
			t.Errorf("key %q does not start with {NS}:", key)
		}
	}
}

func TestKeysLayoutMatchesDocumentedNames(t *testing.T) {
	t.Parallel()

	k := bthredis.NewExportedKeys("NS")
	cases := []struct {
		got  string
		want string
	}{
		{k.Task(7), "{NS}:t:7"},
		{k.Data(7), "{NS}:d:7"},
		{k.Steps(7), "{NS}:st:7"},
		{k.Failures(7), "{NS}:f:7"},
		{k.Queue(2, 3), "{NS}:q:2:3"},
		{k.QueueAll(2), "{NS}:qa:2"},
		{k.Scheduled(2), "{NS}:sched:2"},
		{k.Index(4, 2), "{NS}:idx:4:2"},
		{k.ActiveTypes(2), "{NS}:active:2"},
		{k.TypeSet("d"), "{NS}:ts:d"},
		{k.UniqueKey("k"), "{NS}:k:k"},
		{k.Registry("type"), "{NS}:reg:type"},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Errorf("got %q, want %q", tc.got, tc.want)
		}
	}
}

func TestKeysFixedKeysAreDistinct(t *testing.T) {
	t.Parallel()

	k := bthredis.NewExportedKeys("NS")
	fixed := []string{
		k.Meta(),
		k.SeqID(),
		k.SeqRunner(),
		k.Leased(),
		k.StartBy(),
		k.Paused(),
		k.Runners(),
		k.CronDefinitions(),
		k.Cron(),
		k.CronRevision(),
	}
	seen := make(map[string]struct{}, len(fixed))
	for _, key := range fixed {
		if _, dup := seen[key]; dup {
			t.Errorf("duplicate fixed key %q", key)
		}
		seen[key] = struct{}{}
	}
}

func everyFieldTask() spi.TaskRecord {
	return spi.TaskRecord{
		ID:                42,
		Revision:          5,
		QueueID:           3,
		TypeID:            9,
		PayloadVersion:    2,
		State:             spi.StateQueued,
		Attempts:          1,
		MaxAttempts:       4,
		CreatedAt:         new(time.UnixMilli(testAt - 9_000).UTC()),
		DueAt:             new(time.UnixMilli(testAt - 1_000).UTC()),
		StateChangedAt:    new(time.UnixMilli(testAt - 1_000).UTC()),
		EncodedPayload:    new(`{"order":1}`),
		RunnerID:          new(2),
		LeaseUntil:        new(time.UnixMilli(testAt - 2_000).UTC()),
		ClaimedAt:         new(time.UnixMilli(testAt - 5_000).UTC()),
		Account:           new("acct"),
		Headers:           map[string]string{"trace": "t-1"},
		UniqueKey:         new("key-1"),
		KeyKeep:           new(5 * time.Minute),
		KeyUntil:          new(time.UnixMilli(testAt + 60_000).UTC()),
		RetryPolicy:       new(`{"kind":"fixed"}`),
		ScheduleID:        new("nightly"),
		RetryOf:           new(int64(41)),
		StartBy:           new(time.UnixMilli(testAt + 3_600_000).UTC()),
		MaxRunTime:        new(10 * time.Minute),
		CancelRequestedAt: new(time.UnixMilli(testAt - 500).UTC()),
		CancelReason:      new("operator"),
		Progress:          new("half"),
		Steps: map[string]spi.StepResult{
			"charge": {At: time.UnixMilli(testAt - 4_000).UTC(), Result: new("ok")},
		},
		Failures: []spi.FailureInfo{
			{
				Attempt: 1,
				At:      new(time.UnixMilli(testAt - 3_000).UTC()),
				Type:    new("java.lang.Boom"),
				Message: new("boom"),
				Stack:   nil,
			},
		},
	}
}

func taskToHash(t *testing.T, rec spi.TaskRecord) map[string]string {
	t.Helper()
	pairs, err := bthredis.ExportTaskFields(rec)
	if err != nil {
		t.Fatalf("TestTaskFields: %v", err)
	}
	h := make(map[string]string, len(pairs)/2+5)
	for i := 0; i < len(pairs); i += 2 {
		h[pairs[i]] = pairs[i+1]
	}
	h["state"] = strconv.Itoa(rec.State.Code())
	h["due"] = strconv.FormatInt(rec.DueAt.UnixMilli(), 10)
	h["sc"] = strconv.FormatInt(rec.StateChangedAt.UnixMilli(), 10)
	if rec.Steps == nil {
		h["hs"] = "0"
	} else {
		h["hs"] = "1"
	}
	if rec.Failures == nil {
		h["fc"] = "0"
	} else {
		h["fc"] = "1"
	}
	return h
}

func makeClaimEntry(t *testing.T, rec spi.TaskRecord, h map[string]string, fields []string) []any {
	t.Helper()
	e := make([]any, 0, 4+len(fields))
	e = append(e, strconv.FormatInt(rec.ID, 10))
	if rec.EncodedPayload == nil {
		e = append(e, nil)
	} else {
		e = append(e, *rec.EncodedPayload)
	}
	if rec.Steps == nil {
		e = append(e, nil)
	} else {
		enc, err := spi.EncodeSteps(rec.Steps)
		if err != nil {
			t.Fatalf("EncodeSteps: %v", err)
		}
		e = append(e, *enc)
	}
	if rec.Failures == nil {
		e = append(e, []any{})
	} else {
		fl := make([]any, len(rec.Failures))
		for i, f := range rec.Failures {
			enc, err := spi.EncodeFailure(f)
			if err != nil {
				t.Fatalf("EncodeFailure: %v", err)
			}
			fl[i] = enc
		}
		e = append(e, fl)
	}
	for _, f := range fields {
		if v, ok := h[f]; ok {
			e = append(e, v)
		} else {
			e = append(e, nil)
		}
	}
	return e
}

func leasedCopy(rec spi.TaskRecord) spi.TaskRecord {
	out := rec.Clone()
	out.State = spi.StateLeased
	out.Revision = rec.Revision + 1
	out.Attempts = rec.Attempts + 1
	out.StateChangedAt = new(time.UnixMilli(testAt).UTC())
	out.ClaimedAt = new(time.UnixMilli(testAt).UTC())
	out.LeaseUntil = new(time.UnixMilli(testLeaseUntil).UTC())
	out.RunnerID = new(testRunner)
	return out
}

func TestTaskHashesClaimEntryDecodesToLeasedTaskAndMatchesHashRead(t *testing.T) {
	t.Parallel()

	rec := everyFieldTask()
	h := taskToHash(t, rec)
	entry := makeClaimEntry(t, rec, h, bthredis.ExportClaimFields())

	claimed, err := bthredis.ExportFromClaim(entry, testAt, testLeaseUntil, testRunner)
	if err != nil {
		t.Fatalf("TestFromClaim: %v", err)
	}
	want := leasedCopy(rec)
	if !reflect.DeepEqual(claimed, want) {
		t.Fatalf("claimed mismatch:\ngot:  %+v\nwant: %+v", claimed, want)
	}

	h["state"] = strconv.Itoa(spi.StateLeased.Code())
	h["sc"] = strconv.FormatInt(testAt, 10)
	h["rev"] = strconv.Itoa(rec.Revision + 1)
	h["att"] = strconv.Itoa(rec.Attempts + 1)
	h["ca"] = strconv.FormatInt(testAt, 10)
	h["lease"] = strconv.FormatInt(testLeaseUntil, 10)
	h["wid"] = strconv.Itoa(testRunner)

	stepsEnc, err := spi.EncodeSteps(rec.Steps)
	if err != nil {
		t.Fatalf("EncodeSteps: %v", err)
	}
	failEnc := make([]string, len(rec.Failures))
	for i, f := range rec.Failures {
		enc, err := spi.EncodeFailure(f)
		if err != nil {
			t.Fatalf("EncodeFailure: %v", err)
		}
		failEnc[i] = enc
	}
	fromH, err := bthredis.ExportFromHash(rec.ID, h, rec.EncodedPayload, stepsEnc, failEnc)
	if err != nil {
		t.Fatalf("TestFromHash: %v", err)
	}
	if !reflect.DeepEqual(fromH, claimed) {
		t.Fatalf("fromHash mismatch:\ngot:  %+v\nwant: %+v", fromH, claimed)
	}
}

func TestTaskHashesClaimEntryRequiredFieldsOnly(t *testing.T) {
	t.Parallel()

	rec := spi.TaskRecord{
		ID:             8,
		Revision:       1,
		QueueID:        1,
		TypeID:         1,
		State:          spi.StateQueued,
		MaxAttempts:    3,
		CreatedAt:      new(time.UnixMilli(testAt - 9_000).UTC()),
		DueAt:          new(time.UnixMilli(testAt - 1_000).UTC()),
		StateChangedAt: new(time.UnixMilli(testAt - 1_000).UTC()),
	}
	entry := makeClaimEntry(t, rec, taskToHash(t, rec), bthredis.ExportClaimFields())
	claimed, err := bthredis.ExportFromClaim(entry, testAt, testLeaseUntil, testRunner)
	if err != nil {
		t.Fatalf("TestFromClaim: %v", err)
	}
	want := leasedCopy(rec)
	if !reflect.DeepEqual(claimed, want) {
		t.Fatalf("claimed mismatch:\ngot:  %+v\nwant: %+v", claimed, want)
	}
	if claimed.EncodedPayload != nil || claimed.Headers != nil || claimed.Steps != nil ||
		claimed.Failures != nil || claimed.RetryOf != nil || claimed.KeyKeep != nil {
		t.Errorf("optional fields should be nil, got %+v", claimed)
	}
}

func TestTaskHashesClaimEntryWrongShapeIsStoreErrorWithoutQuotingValues(t *testing.T) {
	t.Parallel()

	rec := everyFieldTask()
	full := makeClaimEntry(t, rec, taskToHash(t, rec), bthredis.ExportClaimFields())
	shorter := full[:len(full)-1]

	_, err := bthredis.ExportFromClaim(shorter, testAt, testLeaseUntil, testRunner)
	if !errors.Is(err, spi.ErrStore) {
		t.Fatalf("shorter entry error = %v, want ErrStore", err)
	}
	if !strings.Contains(err.Error(), fmt.Sprintf("%d values", len(full)-1)) {
		t.Errorf("error %q missing value count", err.Error())
	}
	if strings.Contains(err.Error(), "order") {
		t.Errorf("error %q leaked payload value", err.Error())
	}

	_, err = bthredis.ExportFromClaim("secret", testAt, testLeaseUntil, testRunner)
	if !errors.Is(err, spi.ErrStore) {
		t.Fatalf("string entry error = %v, want ErrStore", err)
	}
	if !strings.Contains(err.Error(), "string") || strings.Contains(err.Error(), "secret") {
		t.Errorf("error %q should mention type without leaking value", err.Error())
	}

	_, err = bthredis.ExportFromClaim(nil, testAt, testLeaseUntil, testRunner)
	if !errors.Is(err, spi.ErrStore) || !strings.Contains(err.Error(), "null") {
		t.Errorf("nil entry error = %v, want ErrStore containing null", err)
	}
}

func TestTaskHashesClaimValueNotTextNamesTaskAndField(t *testing.T) {
	t.Parallel()

	rec := everyFieldTask()
	fields := bthredis.ExportClaimFields()
	e := makeClaimEntry(t, rec, taskToHash(t, rec), fields)
	qIdx := slices.Index(fields, "q")
	e[4+qIdx] = int64(3)

	_, err := bthredis.ExportFromClaim(e, testAt, testLeaseUntil, testRunner)
	if !errors.Is(err, spi.ErrStore) {
		t.Fatalf("err = %v, want ErrStore", err)
	}
	if !strings.Contains(err.Error(), "task 42") || !strings.Contains(err.Error(), "int64 as q") {
		t.Errorf("unexpected error message: %q", err.Error())
	}
}

func TestTaskHashesMalformedClaimIDIsStoreError(t *testing.T) {
	t.Parallel()

	rec := everyFieldTask()
	e := makeClaimEntry(t, rec, taskToHash(t, rec), bthredis.ExportClaimFields())
	e[0] = "4x2"

	_, err := bthredis.ExportFromClaim(e, testAt, testLeaseUntil, testRunner)
	if !errors.Is(err, spi.ErrStore) || !strings.Contains(err.Error(), "malformed task id 4x2") {
		t.Fatalf("err = %v, want ErrStore with malformed task id 4x2", err)
	}
}

func TestTaskHashesUnreadableStoredValueNamesTaskOnBothPaths(t *testing.T) {
	t.Parallel()

	rec := everyFieldTask()
	badFields := []struct {
		key string
		val string
	}{
		{"rev", "five"},
		{"state", "9"},
		{"due", "soon"},
		{"hdr", "{not json"},
		{"rof", "41a"},
	}
	for _, bf := range badFields {
		h := taskToHash(t, rec)
		h[bf.key] = bf.val

		_, err := bthredis.ExportFromClaim(makeClaimEntry(t, rec, h, bthredis.ExportClaimFields()), testAt, testLeaseUntil, testRunner)
		var unreadable *spi.UnreadableTaskError
		if !errors.As(err, &unreadable) || unreadable.TaskID != 42 || !strings.Contains(err.Error(), "task 42") {
			t.Errorf("fromClaim(%s): err = %v, want UnreadableTaskError for task 42", bf.key, err)
		}

		_, err = bthredis.ExportFromHash(rec.ID, h, nil, nil, nil)
		unreadable = nil
		if !errors.As(err, &unreadable) || unreadable.TaskID != 42 || !strings.Contains(err.Error(), "task 42") {
			t.Errorf("fromHash(%s): err = %v, want UnreadableTaskError for task 42", bf.key, err)
		}
	}

	_, err := bthredis.ExportFromHash(rec.ID, taskToHash(t, rec), nil, nil, []string{"[1]"})
	var unreadable *spi.UnreadableTaskError
	if !errors.As(err, &unreadable) || unreadable.TaskID != 42 {
		t.Errorf("fromHash(bad failure): err = %v, want UnreadableTaskError for task 42", err)
	}
}

func TestTaskHashesMissingClaimFieldFailsLoudly(t *testing.T) {
	t.Parallel()

	rec := everyFieldTask()
	var withoutAccount []string
	for _, f := range bthredis.ExportClaimFields() {
		if f != "acc" {
			withoutAccount = append(withoutAccount, f)
		}
	}
	entry := makeClaimEntry(t, rec, taskToHash(t, rec), withoutAccount)

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic for missing claim field acc")
		}
		if !strings.Contains(fmt.Sprint(r), "does not carry the task field acc") {
			t.Errorf("unexpected panic message: %v", r)
		}
	}()
	_, _ = bthredis.ExportFromClaimWithFields(entry, withoutAccount, testAt, testLeaseUntil, testRunner)
}

func TestTaskHashesReorderedClaimFieldsDecodeSameTask(t *testing.T) {
	t.Parallel()

	rec := everyFieldTask()
	fields := bthredis.ExportClaimFields()
	slices.Reverse(fields)
	entry := makeClaimEntry(t, rec, taskToHash(t, rec), fields)

	claimed, err := bthredis.ExportFromClaimWithFields(entry, fields, testAt, testLeaseUntil, testRunner)
	if err != nil {
		t.Fatalf("TestFromClaimWithFields: %v", err)
	}
	want := leasedCopy(rec)
	if !reflect.DeepEqual(claimed, want) {
		t.Fatalf("reordered claimed mismatch:\ngot:  %+v\nwant: %+v", claimed, want)
	}
}

func TestTaskHashesDuplicateFieldRefused(t *testing.T) {
	t.Parallel()

	if got := bthredis.ExportFieldPositions(bthredis.ExportClaimFields(), 4); len(got) != len(bthredis.ExportClaimFields()) {
		t.Fatalf("positions len = %d, want %d", len(got), len(bthredis.ExportClaimFields()))
	}

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic for duplicate field")
		}
		if !strings.Contains(fmt.Sprint(r), "rev is listed twice") {
			t.Errorf("unexpected panic: %v", r)
		}
	}()
	_ = bthredis.ExportFieldPositions([]string{"rev", "q", "rev"}, 4)
}

func TestClaimScriptHasEveryFieldPositionFilledIn(t *testing.T) {
	t.Parallel()

	placeholderRe := regexp.MustCompile(`@[A-Za-z]+@`)
	for name, sc := range bthredis.ExportAllScripts() {
		if len(sc.SHA) != 40 {
			t.Errorf("script %s sha %q has len %d, want 40", name, sc.SHA, len(sc.SHA))
		}
		if m := placeholderRe.FindString(sc.Src); m != "" {
			t.Errorf("script %s still contains unreplaced placeholder %q", name, m)
		}
	}
	statePos := slices.Index(bthredis.ExportClaimFields(), "state") + 1
	wantCheck := fmt.Sprintf("v[%d] == '0'", statePos)
	if !strings.Contains(bthredis.ExportClaimScript(), wantCheck) {
		t.Errorf("CLAIM script missing %q", wantCheck)
	}
}

func TestNewStoreClientIsRequired(t *testing.T) {
	t.Parallel()

	_, err := bthredis.NewStore(nil, "ok")
	if !errors.Is(err, spi.ErrConfiguration) {
		t.Fatalf("NewStore(nil, ok) err = %v, want ErrConfiguration", err)
	}
	if !strings.Contains(err.Error(), "Redis client is required") {
		t.Errorf("unexpected message: %q", err.Error())
	}
}

func TestNewStoreNamespaceValidation(t *testing.T) {
	t.Parallel()

	client := unconnectedClient(t)
	for _, bad := range []string{"", " ", "\t\n", "a{b", "a}b"} {
		_, err := bthredis.NewStore(client, bad)
		if !errors.Is(err, spi.ErrConfiguration) {
			t.Errorf("NewStore(client, %q) err = %v, want ErrConfiguration", bad, err)
			continue
		}
		if !strings.Contains(err.Error(), "namespace cannot be blank or contain braces") {
			t.Errorf("NewStore(client, %q) unexpected message: %q", bad, err.Error())
		}
	}
}

func TestNewStoreIndependentInstancesAndMetadata(t *testing.T) {
	t.Parallel()

	client := unconnectedClient(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	first, err := bthredis.NewStore(client, "first", bthredis.WithLogger(logger))
	if err != nil {
		t.Fatalf("first NewStore: %v", err)
	}
	second, err := bthredis.NewStore(client, "second")
	if err != nil {
		t.Fatalf("second NewStore: %v", err)
	}

	if bthredis.ExportStoreNamespace(first) != "first" || bthredis.ExportStoreNamespace(second) != "second" {
		t.Fatalf("namespaces = %q, %q", bthredis.ExportStoreNamespace(first), bthredis.ExportStoreNamespace(second))
	}
	if info := first.Info(); info.Engine != "redis" || info.SchemaVersion != bthredis.SchemaVersion {
		t.Errorf("Info() = %+v, want redis v%d", info, bthredis.SchemaVersion)
	}
	if got := first.String(); got != "RedisTaskStore[first]" {
		t.Errorf("String() = %q", got)
	}
	n, err := first.ReleaseKeys(t.Context(), 10)
	if err != nil || n != 0 {
		t.Errorf("ReleaseKeys(10) = %d, %v, want 0, nil", n, err)
	}
	if _, err := first.ReleaseKeys(t.Context(), 0); !errors.Is(err, spi.ErrValidation) {
		t.Errorf("ReleaseKeys(0) err = %v, want ErrValidation", err)
	}
}

func unconnectedClient(t *testing.T) *goredis.Client {
	t.Helper()
	c := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1"})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestInitChecksAgainstLocalFakeServer verifies Init's INFO memory, HPEXPIREAT, and schema
// version checks plus EVALSHA -> NOSCRIPT -> EVAL fallback using a loopback RESP server.
func TestInitChecksAgainstLocalFakeServer(t *testing.T) {
	t.Parallel()

	t.Run("happy path with NOSCRIPT fallback to EVAL", func(t *testing.T) {
		t.Parallel()
		var evalSawScript atomic.Bool
		srv := startFakeRESPServer(t, func(cmd []string) string {
			switch strings.ToUpper(cmd[0]) {
			case "CLIENT":
				return "+OK\r\n"
			case "INFO":
				body := "# Memory\r\nmaxmemory_policy:noeviction\r\n"
				return fmt.Sprintf("$%d\r\n%s\r\n", len(body), body)
			case "HPEXPIREAT":
				return "*1\r\n:-2\r\n"
			case "EVALSHA":
				return "-NOSCRIPT No matching script. Please use EVAL.\r\n"
			case "EVAL":
				evalSawScript.Store(true)
				return "$1\r\n8\r\n"
			default:
				return "+OK\r\n"
			}
		})

		store := newLocalStore(t, srv.addr, "app", nil)
		if err := store.Init(t.Context()); err != nil {
			t.Fatalf("Init: %v", err)
		}
		if !evalSawScript.Load() {
			t.Error("expected EVALSHA NOSCRIPT to fall back to EVAL")
		}
	})

	t.Run("eviction policy active returns ErrConfiguration", func(t *testing.T) {
		t.Parallel()
		srv := startFakeRESPServer(t, func(cmd []string) string {
			switch strings.ToUpper(cmd[0]) {
			case "INFO":
				body := "maxmemory_policy:allkeys-lru\r\n"
				return fmt.Sprintf("$%d\r\n%s\r\n", len(body), body)
			default:
				return "+OK\r\n"
			}
		})
		store := newLocalStore(t, srv.addr, "app", nil)
		err := store.Init(t.Context())
		if !errors.Is(err, spi.ErrConfiguration) || !strings.Contains(err.Error(), "allkeys-lru") {
			t.Fatalf("Init err = %v, want ErrConfiguration naming allkeys-lru", err)
		}
	})

	t.Run("INFO refused by ACL logs warning and continues", func(t *testing.T) {
		t.Parallel()
		srv := startFakeRESPServer(t, func(cmd []string) string {
			switch strings.ToUpper(cmd[0]) {
			case "INFO":
				return "-NOPERM this user has no permissions to run the 'info' command\r\n"
			case "HPEXPIREAT":
				return "*1\r\n:-2\r\n"
			case "EVALSHA":
				return "$1\r\n8\r\n"
			default:
				return "+OK\r\n"
			}
		})
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		store := newLocalStore(t, srv.addr, "app", logger)
		if err := store.Init(t.Context()); err != nil {
			t.Fatalf("Init: %v", err)
		}
		if !strings.Contains(logBuf.String(), "INFO memory") {
			t.Errorf("expected warning about INFO memory, got %q", logBuf.String())
		}
	})

	t.Run("unsupported HPEXPIREAT returns ErrConfiguration", func(t *testing.T) {
		t.Parallel()
		srv := startFakeRESPServer(t, func(cmd []string) string {
			switch strings.ToUpper(cmd[0]) {
			case "INFO":
				body := "maxmemory_policy:noeviction\r\n"
				return fmt.Sprintf("$%d\r\n%s\r\n", len(body), body)
			case "HPEXPIREAT":
				return "-ERR unknown command 'HPEXPIREAT'\r\n"
			default:
				return "+OK\r\n"
			}
		})
		store := newLocalStore(t, srv.addr, "app", nil)
		err := store.Init(t.Context())
		if !errors.Is(err, spi.ErrConfiguration) || !strings.Contains(err.Error(), "HPEXPIREAT") {
			t.Fatalf("Init err = %v, want ErrConfiguration mentioning HPEXPIREAT", err)
		}
	})

	t.Run("missing or mismatched schema version returns ErrStore", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name    string
			reply   string
			wantMsg string
		}{
			{"missing", "$0\r\n\r\n", "without a schema version"},
			{"mismatch", "$1\r\n7\r\n", "has schema version 7, expected 8"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				srv := startFakeRESPServer(t, func(cmd []string) string {
					switch strings.ToUpper(cmd[0]) {
					case "INFO":
						body := "maxmemory_policy:noeviction\r\n"
						return fmt.Sprintf("$%d\r\n%s\r\n", len(body), body)
					case "HPEXPIREAT":
						return "*1\r\n:-2\r\n"
					case "EVALSHA":
						return tc.reply
					default:
						return "+OK\r\n"
					}
				})
				store := newLocalStore(t, srv.addr, "app", nil)
				err := store.Init(t.Context())
				if !errors.Is(err, spi.ErrStore) || !strings.Contains(err.Error(), tc.wantMsg) {
					t.Fatalf("Init err = %v, want ErrStore containing %q", err, tc.wantMsg)
				}
			})
		}
	})
}

func newLocalStore(t *testing.T, addr, ns string, logger *slog.Logger) *bthredis.Store {
	t.Helper()
	client := goredis.NewClient(&goredis.Options{
		Addr:            addr,
		Protocol:        2,
		DisableIdentity: true,
		MaxRetries:      -1,
	})
	t.Cleanup(func() { _ = client.Close() })
	var opts []bthredis.Option
	if logger != nil {
		opts = append(opts, bthredis.WithLogger(logger))
	}
	store, err := bthredis.NewStore(client, ns, opts...)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return store
}

type fakeRESPServer struct {
	addr string
	ln   net.Listener
	wg   sync.WaitGroup
}

func startFakeRESPServer(t *testing.T, handle func(cmd []string) string) *fakeRESPServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen 127.0.0.1:0: %v", err)
	}
	srv := &fakeRESPServer{addr: ln.Addr().String(), ln: ln}
	srv.wg.Go(func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			srv.wg.Go(func() {
				defer conn.Close()
				r := bufio.NewReader(conn)
				for {
					cmd, err := readRESPCommandArgs(r)
					if err != nil {
						return
					}
					var resp string
					if strings.EqualFold(cmd[0], "HELLO") {
						resp = "*2\r\n$5\r\nproto\r\n:2\r\n"
					} else {
						resp = handle(cmd)
					}
					if _, err := io.WriteString(conn, resp); err != nil {
						return
					}
				}
			})
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		srv.wg.Wait()
	})
	return srv
}

func readRESPCommandArgs(r *bufio.Reader) ([]string, error) {
	prefix, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	if prefix != '*' {
		return nil, fmt.Errorf("expected '*', got %q", prefix)
	}
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	count, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		return nil, err
	}
	args := make([]string, count)
	for i := range count {
		b, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		if b != '$' {
			return nil, fmt.Errorf("expected '$', got %q", b)
		}
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		n, err := strconv.Atoi(strings.TrimSpace(lenLine))
		if err != nil {
			return nil, err
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args[i] = string(buf[:n])
	}
	return args, nil
}

func respBulkArray(items ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(items))
	for _, s := range items {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(s), s)
	}
	return b.String()
}

func TestRedis502HardeningUnit(t *testing.T) {
	t.Parallel()

	t.Run("PauseQueue uses PAUSE_QUEUE script", func(t *testing.T) {
		t.Parallel()
		pauseSHA := bthredis.ExportAllScripts()["PAUSE_QUEUE"].SHA
		var sawPauseScript atomic.Bool
		var sawQueueArg atomic.Value
		srv := startFakeRESPServer(t, func(cmd []string) string {
			switch strings.ToUpper(cmd[0]) {
			case "EVALSHA":
				if len(cmd) >= 6 && cmd[1] == pauseSHA {
					sawPauseScript.Store(true)
					sawQueueArg.Store(cmd[5])
					return ":1\r\n"
				}
				return "-NOSCRIPT\r\n"
			default:
				return "+OK\r\n"
			}
		})
		store := newLocalStore(t, srv.addr, "app", nil)
		if err := store.PauseQueue(t.Context(), 7, true); err != nil {
			t.Fatalf("PauseQueue: %v", err)
		}
		if !sawPauseScript.Load() || sawQueueArg.Load() != "7" {
			t.Fatalf("expected PAUSE_QUEUE script with arg 7, saw=%v arg=%v", sawPauseScript.Load(), sawQueueArg.Load())
		}
	})

	t.Run("TaskByKey returns nil on non-numeric key holder", func(t *testing.T) {
		t.Parallel()
		srv := startFakeRESPServer(t, func(cmd []string) string {
			if strings.ToUpper(cmd[0]) == "GET" {
				return "$11\r\nnot-a-count\r\n"
			}
			return "+OK\r\n"
		})
		store := newLocalStore(t, srv.addr, "app", nil)
		rec, err := store.TaskByKey(t.Context(), "k1")
		if err != nil || rec != nil {
			t.Fatalf("TaskByKey(non-numeric) = (%v, %v), want (nil, nil)", rec, err)
		}
	})

	t.Run("damaged schedule hashes are skipped in batch reads and fail Schedule with ErrIllegalState", func(t *testing.T) {
		t.Parallel()
		goodHash := respBulkArray(
			"ty", "1", "pv", "1", "q", "1", "max", "3", "rev", "2",
			"cron", "*/5 * * * *", "next", "1800000000000",
		)
		badHash := respBulkArray(
			"ty", "SECRET-BAD-VAL", "pv", "1", "q", "1", "max", "3", "rev", "1",
			"cron", "*/5 * * * *", "next", "1800000000000",
		)
		srv := startFakeRESPServer(t, func(cmd []string) string {
			switch strings.ToUpper(cmd[0]) {
			case "ZRANGEBYSCORE":
				// Offset is cmd[len-2], Count is cmd[len-1].
				offset := cmd[len(cmd)-2]
				if offset == "0" {
					return respBulkArray("bad-sched", "1800000000000")
				}
				if offset == "1" {
					return respBulkArray("good-sched", "1800000001000")
				}
				return "*0\r\n"
			case "ZRANGE":
				if len(cmd) >= 4 && cmd[2] == "0" && cmd[3] == "-1" {
					return respBulkArray("bad-sched", "good-sched")
				}
				if slices.ContainsFunc(cmd, func(s string) bool { return strings.EqualFold(s, "BYLEX") }) {
					if cmd[2] == "-" {
						return respBulkArray("bad-sched")
					}
					if cmd[2] == "(bad-sched" {
						return respBulkArray("good-sched")
					}
					return "*0\r\n"
				}
				// UpcomingSchedules offset paging: ZRANGE key start stop
				if cmd[2] == "0" {
					return respBulkArray("bad-sched")
				}
				if cmd[2] == "1" {
					return respBulkArray("good-sched")
				}
				return "*0\r\n"
			case "HGETALL":
				if strings.HasSuffix(cmd[1], ":cron:bad-sched") {
					return badHash
				}
				return goodHash
			default:
				return "+OK\r\n"
			}
		})

		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		store := newLocalStore(t, srv.addr, "app", logger)

		// DueSchedules skips bad-sched and reads on behind it to fill limit=1.
		due, err := store.DueSchedules(t.Context(), time.UnixMilli(testAt+5000).UTC(), 1)
		if err != nil || len(due) != 1 || due[0].ScheduleID != "good-sched" {
			t.Fatalf("DueSchedules = (%+v, %v), want [good-sched]", due, err)
		}
		// Schedules skips bad-sched and reads on behind it to fill limit=1.
		listed, err := store.Schedules(t.Context(), nil, 1)
		if err != nil || len(listed) != 1 || listed[0].Definition.ScheduleID != "good-sched" {
			t.Fatalf("Schedules = (%+v, %v), want [good-sched]", listed, err)
		}
		// UpcomingSchedules skips bad-sched and reads on behind it to fill limit=1.
		upcoming, err := store.UpcomingSchedules(t.Context(), 1)
		if err != nil || len(upcoming) != 1 || upcoming[0].Definition.ScheduleID != "good-sched" {
			t.Fatalf("UpcomingSchedules = (%+v, %v), want [good-sched]", upcoming, err)
		}
		// NextFireTimes skips bad-sched.
		nft, err := store.NextFireTimes(t.Context())
		if err != nil || len(nft) != 1 || nft["good-sched"].IsZero() {
			t.Fatalf("NextFireTimes = (%+v, %v), want only good-sched", nft, err)
		}
		// Warning logged exactly once for bad-sched across all 4 calls.
		if count := strings.Count(logBuf.String(), "bad-sched"); count != 1 {
			t.Fatalf("expected 1 warning for bad-sched, got %d in %q", count, logBuf.String())
		}
		// Direct Schedule(id) fails with ErrIllegalState (NOT ErrStore) and never quotes the corrupt value.
		_, err = store.Schedule(t.Context(), "bad-sched")
		if err == nil || !errors.Is(err, spi.ErrIllegalState) || errors.Is(err, spi.ErrStore) {
			t.Fatalf("Schedule(bad-sched) err = %v, want ErrIllegalState and not ErrStore", err)
		}
		if strings.Contains(err.Error(), "SECRET-BAD-VAL") || !strings.Contains(err.Error(), "bad-sched") {
			t.Fatalf("Schedule(bad-sched) err = %q, must name schedule id and not corrupt value", err.Error())
		}
	})

	t.Run("Runners skips damaged runner hash and non-numeric zset member", func(t *testing.T) {
		t.Parallel()
		goodRunner := respBulkArray(
			"label", "r-ok", "started", "1800000000000", "seen", "1800000005000",
			"running", "2", "accepting", "1", "queues", "[1]", "types", "[1,2]",
		)
		badRunner := respBulkArray(
			"label", "r-bad", "started", "corrupt", "seen", "1800000005000",
			"queues", "[1]", "types", "[1]",
		)
		srv := startFakeRESPServer(t, func(cmd []string) string {
			switch strings.ToUpper(cmd[0]) {
			case "ZRANGE":
				return respBulkArray("not-an-id", "1", "2")
			case "HGETALL":
				if strings.HasSuffix(cmd[1], ":w:1") {
					return badRunner
				}
				return goodRunner
			default:
				return "+OK\r\n"
			}
		})
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		store := newLocalStore(t, srv.addr, "app", logger)

		got, err := store.Runners(t.Context())
		if err != nil || len(got) != 1 || got[0].ID != 2 || got[0].Label != "r-ok" {
			t.Fatalf("Runners = (%+v, %v), want [runner 2]", got, err)
		}
		// Calling Runners a second time must not duplicate warnings.
		if _, err := store.Runners(t.Context()); err != nil {
			t.Fatalf("second Runners: %v", err)
		}
		if count := strings.Count(logBuf.String(), "runner=1"); count != 1 {
			t.Fatalf("expected 1 warning for runner=1, got %d in %q", count, logBuf.String())
		}
	})
}
