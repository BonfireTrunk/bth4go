package spi_test

import (
	"errors"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/spi"
)

func TestRecordJSONRoundTripAndValidation(t *testing.T) {
	t.Parallel()

	// Headers
	if enc, err := spi.EncodeHeaders(nil); err != nil || enc != nil {
		t.Fatalf("EncodeHeaders(nil) = %v, %v", enc, err)
	}
	hEnc, err := spi.EncodeHeaders(map[string]string{"a": "1", "empty": ""})
	if err != nil || hEnc == nil {
		t.Fatalf("EncodeHeaders error: %v", err)
	}
	hDec, err := spi.DecodeHeaders(*hEnc)
	if err != nil || hDec["a"] != "1" || hDec["empty"] != "" {
		t.Fatalf("DecodeHeaders = %v, %v", hDec, err)
	}
	for _, bad := range []string{`[]`, `{"a":1}`, `not json`, `{"a":"1"} trailing`} {
		if _, err := spi.DecodeHeaders(bad); err == nil {
			t.Errorf("DecodeHeaders(%q) succeeded, want error", bad)
		}
	}

	// Steps
	at := time.Date(2026, 3, 15, 10, 20, 30, 123000000, time.UTC)
	steps := map[string]spi.StepResult{
		"s1": {At: at, Result: new(`"ok"`)},
		"s2": {At: at, Result: nil},
	}
	sEnc, err := spi.EncodeSteps(steps)
	if err != nil || sEnc == nil {
		t.Fatalf("EncodeSteps error: %v", err)
	}
	sDec, err := spi.DecodeSteps(*sEnc)
	if err != nil {
		t.Fatalf("DecodeSteps error: %v", err)
	}
	if !sDec["s1"].At.Equal(at) || sDec["s1"].Result == nil || *sDec["s1"].Result != `"ok"` {
		t.Errorf("s1 mismatch: %+v", sDec["s1"])
	}
	if !sDec["s2"].At.Equal(at) || sDec["s2"].Result != nil {
		t.Errorf("s2 mismatch: %+v", sDec["s2"])
	}
	for _, bad := range []string{`[]`, `{"s1":1}`, `{"s1":{}}`, `{"s1":{"at":"bad"}}`, `{"s1":{"at":"2026-01-01T00:00:00Z","result":123}}`} {
		if _, err := spi.DecodeSteps(bad); err == nil {
			t.Errorf("DecodeSteps(%q) succeeded, want error", bad)
		}
	}

	// Failures
	failures := []spi.FailureInfo{
		{Attempt: 1, At: &at, Type: new("io.Err"), Message: new("boom"), Stack: new("trace")},
		{Attempt: 2},
	}
	fEnc, err := spi.EncodeFailures(failures)
	if err != nil || fEnc == nil {
		t.Fatalf("EncodeFailures error: %v", err)
	}
	fDec, err := spi.DecodeFailures(*fEnc)
	if err != nil || len(fDec) != 2 {
		t.Fatalf("DecodeFailures = %v, %v", fDec, err)
	}
	if fDec[0].Attempt != 1 || fDec[0].At == nil || !fDec[0].At.Equal(at) || *fDec[0].Type != "io.Err" {
		t.Errorf("fDec[0] mismatch: %+v", fDec[0])
	}
	if fDec[1].Attempt != 2 || fDec[1].At != nil || fDec[1].Type != nil || fDec[1].Message != nil || fDec[1].Stack != nil {
		t.Errorf("fDec[1] mismatch: %+v", fDec[1])
	}
	for _, bad := range []string{`{}`, `[{"attempt":-1}]`, `[{"attempt":1.5}]`, `[{"attempt":1,"at":"nope"}]`} {
		if _, err := spi.DecodeFailures(bad); err == nil {
			t.Errorf("DecodeFailures(%q) succeeded, want error", bad)
		}
	}
}

func TestClaimRequestValidation(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		req  spi.ClaimRequest
	}{
		{name: "empty grants", req: spi.ClaimRequest{Count: 1}},
		{name: "duplicate queue", req: spi.ClaimRequest{Grants: []spi.QueueGrant{{QueueID: 1, Share: 1, Cap: 1}, {QueueID: 1, Share: 1, Cap: 1}}, Count: 1}},
		{name: "share exceeds cap", req: spi.ClaimRequest{Grants: []spi.QueueGrant{{QueueID: 1, Share: 3, Cap: 2}}, Count: 1}},
		{name: "negative share", req: spi.ClaimRequest{Grants: []spi.QueueGrant{{QueueID: 1, Share: -1, Cap: 2}}, Count: 1}},
		{name: "zero count", req: spi.ClaimRequest{Grants: []spi.QueueGrant{{QueueID: 1, Share: 1, Cap: 2}}, Count: 0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.req.Validate(); !errors.Is(err, btherr.ErrValidation) {
				t.Errorf("Validate() = %v, want ErrValidation", err)
			}
		})
	}
}

func TestStoredScheduleNormalization(t *testing.T) {
	t.Parallel()

	d := 1500*time.Millisecond + 777*time.Microsecond
	mr := 2500*time.Millisecond + 999*time.Microsecond
	s := (spi.StoredSchedule{
		ScheduleID: "s1",
		FixedDelay: &d,
		MaxRunTime: &mr,
	}).Normalize()
	if *s.FixedDelay != 1500*time.Millisecond {
		t.Errorf("FixedDelay = %v, want 1.5s", *s.FixedDelay)
	}
	if *s.MaxRunTime != 2500*time.Millisecond {
		t.Errorf("MaxRunTime = %v, want 2.5s", *s.MaxRunTime)
	}
}
