package bth

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

type samplePayload struct {
	Name  string `json:"name"`
	Count int    `json:"count"`
}

type upperCodec struct{}

func (upperCodec) Encode(s string) (string, error) { return strings.ToUpper(s), nil }
func (upperCodec) Decode(s string) (string, error) { return strings.ToLower(s), nil }

func TestRetryPolicies(t *testing.T) {
	t.Parallel()

	t.Run("FixedRetry", func(t *testing.T) {
		p, err := FixedRetry(5 * time.Second)
		if err != nil {
			t.Fatalf("FixedRetry: %v", err)
		}
		tv := NewTaskView(spi.TaskRecord{ID: 1, Attempts: 3}, "general", "job")
		d := p.Decide(tv, errors.New("boom"))
		if d.Dead || d.Delay != 5*time.Second {
			t.Fatalf("got %+v, want Delay=5s Dead=false", d)
		}
		if _, err := FixedRetry(-time.Millisecond); !errors.Is(err, ErrConfiguration) {
			t.Fatalf("expected ConfigurationError for negative delay, got %v", err)
		}
	})

	t.Run("ExponentialRetryBoundsAndJitter", func(t *testing.T) {
		p, err := ExponentialRetry(time.Second, 10*time.Second)
		if err != nil {
			t.Fatalf("ExponentialRetry: %v", err)
		}
		for attempt := 1; attempt <= 6; attempt++ {
			tv := NewTaskView(spi.TaskRecord{ID: 1, Attempts: attempt}, "general", "job")
			for range 20 {
				d := p.Decide(tv, nil)
				if d.Dead {
					t.Fatalf("unexpected Dead decision")
				}
				if d.Delay < 0 || d.Delay > 10*time.Second {
					t.Fatalf("attempt %d delay %v out of [0, 10s]", attempt, d.Delay)
				}
			}
		}
		if _, err := ExponentialRetry(-time.Second, time.Second); !errors.Is(err, ErrConfiguration) {
			t.Fatalf("expected ConfigurationError for negative base, got %v", err)
		}
		if _, err := ExponentialRetry(time.Second, -time.Second); !errors.Is(err, ErrConfiguration) {
			t.Fatalf("expected ConfigurationError for negative cap, got %v", err)
		}
	})

	t.Run("DefaultRetryPolicyAndNamedResolution", func(t *testing.T) {
		def := DefaultRetryPolicy()
		fixed, err := FixedRetry(2 * time.Second)
		if err != nil {
			t.Fatalf("FixedRetry: %v", err)
		}
		rp := newRetryPolicies(def, map[string]RetryPolicy{"fast": fixed})
		if rp.resolve(nil) == nil {
			t.Fatal("expected default policy for nil name")
		}
		fastName := "fast"
		if rp.resolve(&fastName) == nil {
			t.Fatal("expected fast policy")
		}
		missing := "missing"
		if rp.resolve(&missing) != nil {
			t.Fatal("expected nil for unknown policy")
		}
	})
}

func TestRequestValidation(t *testing.T) {
	t.Parallel()

	tt := MustTaskType[samplePayload]("send-email")

	req, err := NewRequest(tt, samplePayload{Name: "a", Count: 1}).
		Queue("mail").
		Account("acct-1").
		Delay(30*time.Second).
		UniqueKeyWith("k-1", MustKeepAfterDone(time.Minute)).
		MaxAttempts(5).
		Header("trace", "abc").
		MaxRunTime(5 * time.Minute).
		RetryPolicy("fast").
		ID(42).
		Build()
	if err != nil {
		t.Fatalf("valid request failed: %v", err)
	}
	if req.ID() == nil || *req.ID() != 42 {
		t.Fatalf("unexpected ID: %v", req.ID())
	}
	if req.MaxAttempts() == nil || *req.MaxAttempts() != 5 {
		t.Fatalf("unexpected MaxAttempts: %v", req.MaxAttempts())
	}

	cases := []struct {
		name string
		fn   func() (*TaskRequest, error)
	}{
		{"negative delay", func() (*TaskRequest, error) {
			return NewRequest(tt, samplePayload{}).Delay(-time.Second).Build()
		}},
		{"reserved sched prefix", func() (*TaskRequest, error) {
			return NewRequest(tt, samplePayload{}).UniqueKey("sched:daily").Build()
		}},
		{"blank unique key", func() (*TaskRequest, error) {
			return NewRequest(tt, samplePayload{}).UniqueKey("   ").Build()
		}},
		{"nul in header", func() (*TaskRequest, error) {
			return NewRequest(tt, samplePayload{}).Header("a", "b\x00c").Build()
		}},
		{"zero maxAttempts", func() (*TaskRequest, error) {
			return NewRequest(tt, samplePayload{}).MaxAttempts(0).Build()
		}},
		{"excessive maxAttempts", func() (*TaskRequest, error) {
			return NewRequest(tt, samplePayload{}).MaxAttempts(MaxAttempts + 1).Build()
		}},
		{"non-positive id", func() (*TaskRequest, error) {
			return NewRequest(tt, samplePayload{}).ID(0).Build()
		}},
		{"zero maxRunTime", func() (*TaskRequest, error) {
			return NewRequest(tt, samplePayload{}).MaxRunTime(0).Build()
		}},
		{"blank retryPolicy", func() (*TaskRequest, error) {
			return NewRequest(tt, samplePayload{}).RetryPolicy(" ").Build()
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.fn(); !errors.Is(err, ErrValidation) {
				t.Fatalf("expected ValidationError for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestScheduleValidation(t *testing.T) {
	t.Parallel()

	vt := MustVoidTaskType("cleanup")

	cronDef, err := NewVoidCronSchedule("daily", vt, "0 3 * * *", OverlapSkip)
	if err != nil {
		t.Fatalf("NewVoidCronSchedule: %v", err)
	}
	if cronDef.IsFixedDelay() || cronDef.Overlap() != OverlapSkip {
		t.Fatalf("unexpected cronDef: %+v", cronDef)
	}

	fdDef, err := NewVoidFixedDelaySchedule("poll", vt, 5*time.Second)
	if err != nil {
		t.Fatalf("NewVoidFixedDelaySchedule: %v", err)
	}
	if !fdDef.IsFixedDelay() || *fdDef.FixedDelay() != 5*time.Second {
		t.Fatalf("unexpected fdDef: %+v", fdDef)
	}

	if _, err := NewVoidCronSchedule("bad-overlap", vt, "* * * * *", 0); !errors.Is(err, ErrValidation) {
		t.Fatalf("expected ValidationError for missing overlap, got %v", err)
	}
	if _, err := NewVoidFixedDelaySchedule("too-fast", vt, 500*time.Millisecond); !errors.Is(err, ErrValidation) {
		t.Fatalf("expected ValidationError for fixedDelay < 1s, got %v", err)
	}
	if _, err := NewVoidCronSchedule(" ", vt, "* * * * *", OverlapAllow); !errors.Is(err, ErrValidation) {
		t.Fatalf("expected ValidationError for blank id, got %v", err)
	}
	if _, err := MisfireCatchUp(0); !errors.Is(err, ErrValidation) {
		t.Fatalf("expected ValidationError for catchUp 0, got %v", err)
	}
}

func TestEnqueueFailedErrorRetryRequests(t *testing.T) {
	t.Parallel()

	vt := MustVoidTaskType("work")
	r0 := NewVoidRequest(vt).MustBuild()
	r1 := NewVoidRequest(vt).MustBuild()
	r2 := NewVoidRequest(vt).MustBuild()
	r3 := NewVoidRequest(vt).ID(99).MustBuild()
	reqs := []*TaskRequest{r0, r1, r2, r3}

	// r0 settled, r1 uncertain (in-flight chunk failed), r2 known not stored, r3 caller ID.
	ef, err := NewEnqueueFailedError(
		[]int64{10, 11, 12, 99},
		[]EnqueueResult{AcceptedResult(10, true)},
		map[int]bool{2: true},
		errors.New("network blip"),
	)
	if err != nil {
		t.Fatalf("NewEnqueueFailedError: %v", err)
	}
	if ef.StoredCount() != 1 {
		t.Fatalf("StoredCount=%d, want 1", ef.StoredCount())
	}
	firstID, ok := ef.ID()
	if !ok || firstID != 10 {
		t.Fatalf("ID=(%d, %v), want (10, true)", firstID, ok)
	}

	retry, err := ef.RetryRequests(reqs)
	if err != nil {
		t.Fatalf("RetryRequests: %v", err)
	}
	if len(retry) != 3 {
		t.Fatalf("len(retry)=%d, want 3", len(retry))
	}
	if retry[0].ID() == nil || *retry[0].ID() != 11 {
		t.Fatalf("uncertain request should keep assigned id 11, got %v", retry[0].ID())
	}
	if retry[1].ID() != nil {
		t.Fatalf("notStored request should have nil id, got %v", *retry[1].ID())
	}
	if retry[2].ID() == nil || *retry[2].ID() != 99 {
		t.Fatalf("caller-id request should preserve id 99, got %v", retry[2].ID())
	}

	// Empty ids returns a shallow copy of all original requests.
	efEmpty, err := NewEnqueueFailedError(nil, nil, nil, errors.New("pre-write"))
	if err != nil {
		t.Fatalf("NewEnqueueFailedError empty: %v", err)
	}
	allRetry, err := efEmpty.RetryRequests(reqs)
	if err != nil || len(allRetry) != len(reqs) {
		t.Fatalf("RetryRequests empty ids: len=%d err=%v", len(allRetry), err)
	}
}

func TestCodecs(t *testing.T) {
	t.Parallel()

	codecs := NewCodecs(DefaultJSONMapper())
	jsonType := MustTaskType[samplePayload]("json-job")
	enc, err := Encode(codecs, jsonType, samplePayload{Name: "alpha", Count: 7})
	if err != nil {
		t.Fatalf("Encode JSON: %v", err)
	}
	dec, err := Decode(codecs, jsonType, enc)
	if err != nil || dec.Name != "alpha" || dec.Count != 7 {
		t.Fatalf("Decode JSON: got %+v err=%v", dec, err)
	}

	customType := MustTaskTypeWithCodec("codec-job", upperCodec{})
	noMapper := NewCodecs(nil)
	enc2, err := Encode(noMapper, customType, "Hello")
	if err != nil || *enc2 != "HELLO" {
		t.Fatalf("Encode custom: got %v err=%v", enc2, err)
	}
	dec2, err := Decode(noMapper, customType, enc2)
	if err != nil || dec2 != "hello" {
		t.Fatalf("Decode custom: got %q err=%v", dec2, err)
	}

	if _, err := Encode(noMapper, jsonType, samplePayload{}); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("expected ConfigurationError without JSONMapper, got %v", err)
	}

	voidType := MustVoidTaskType("void-job")
	voidEnc, err := Encode(noMapper, voidType, Void{})
	if err != nil || voidEnc != nil {
		t.Fatalf("Void encode should be nil, got %v err=%v", voidEnc, err)
	}

	stepEnc, err := codecs.EncodeStep(samplePayload{Name: "step", Count: 2})
	if err != nil || stepEnc == nil {
		t.Fatalf("EncodeStep: %v", err)
	}
	var stepOut samplePayload
	if err := codecs.DecodeStep(stepEnc, &stepOut); err != nil || stepOut.Name != "step" || stepOut.Count != 2 {
		t.Fatalf("DecodeStep: got %+v err=%v", stepOut, err)
	}
}

func TestQueuesAndPolicies(t *testing.T) {
	t.Parallel()

	q, err := NewQueues("high", "default", "low")
	if err != nil {
		t.Fatalf("NewQueues: %v", err)
	}
	if q.DefaultQueue() != "high" {
		t.Fatalf("default=%q, want high", q.DefaultQueue())
	}
	q, err = q.WithDefault("default")
	if err != nil || q.DefaultQueue() != "default" {
		t.Fatalf("WithDefault: q=%+v err=%v", q, err)
	}
	if _, err := q.WithDefault("missing"); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("expected ConfigurationError for unknown default, got %v", err)
	}
	if _, err := NewQueues("a", "a"); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("expected ConfigurationError for duplicate queue, got %v", err)
	}
	if _, err := NewQueues("a\x00b"); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("expected ConfigurationError for NUL queue, got %v", err)
	}

	p, err := NewQueuePolicy(3, 5)
	if err != nil || p.Weight != 3 || p.MaxConcurrent != 5 {
		t.Fatalf("NewQueuePolicy: %+v err=%v", p, err)
	}
	if _, err := NewQueuePolicy(0, 1); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("expected ConfigurationError for weight 0, got %v", err)
	}
	if _, err := NewQueuePolicy(1, -1); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("expected ConfigurationError for negative maxConcurrent, got %v", err)
	}
}

func TestProcessorRegistry(t *testing.T) {
	t.Parallel()

	reg := NewProcessorRegistry()
	if !reg.IsEmpty() {
		t.Fatal("new registry should be empty")
	}
	t1 := MustVoidTaskType("zeta")
	t2 := MustTaskType[samplePayload]("alpha")
	if err := RegisterVoid(reg, t1, func(context.Context, *TaskContext) error { return nil }); err != nil {
		t.Fatalf("RegisterVoid: %v", err)
	}
	if err := Register(reg, t2, func(context.Context, *TaskContext, samplePayload) error { return nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := RegisterVoid(reg, t1, func(context.Context, *TaskContext) error { return nil }); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("expected ConfigurationError on duplicate registration, got %v", err)
	}
	names := reg.TypeNames()
	if len(names) != 2 || names[0] != "alpha" || names[1] != "zeta" {
		t.Fatalf("TypeNames=%v, want [alpha zeta]", names)
	}
	reg.Freeze()
	t3 := MustVoidTaskType("beta")
	if err := RegisterVoid(reg, t3, func(context.Context, *TaskContext) error { return nil }); !errors.Is(err, ErrConfiguration) {
		t.Fatalf("expected ConfigurationError after Freeze, got %v", err)
	}
}

func TestParseISODuration(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in   string
		want time.Duration
	}{
		{"PT0S", 0},
		{"PT5S", 5 * time.Second},
		{"PT1H30M", 90 * time.Minute},
		{"PT0.5S", 500 * time.Millisecond},
		{"PT2H3M4.25S", 2*time.Hour + 3*time.Minute + 4250*time.Millisecond},
		{"P1DT2H", 26 * time.Hour},
	}
	for _, tc := range cases {
		got, err := parseISODuration(tc.in)
		if err != nil || got != tc.want {
			t.Fatalf("parseISODuration(%q) = (%v, %v), want %v", tc.in, got, err, tc.want)
		}
	}
	for _, bad := range []string{"", "5s", "P", "PT", "PT5X", "PT1..2S"} {
		if _, err := parseISODuration(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}
