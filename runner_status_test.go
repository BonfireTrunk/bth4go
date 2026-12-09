package bth

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

type fixedClock struct {
	now time.Time
}

func (c *fixedClock) Now() time.Time { return c.now }

func TestRunnerStatusRingBufferAndDeduplication(t *testing.T) {
	t.Parallel()

	clk := &fixedClock{now: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	st := newRunnerStatus(clk)

	st.claimed()
	if got := st.lastClaim(); got == nil || !got.Equal(clk.now) {
		t.Fatalf("lastClaim=%v, want %v", got, clk.now)
	}
	clk.now = clk.now.Add(time.Second)
	st.maintained()
	if got := st.lastMaintenance(); got == nil || !got.Equal(clk.now) {
		t.Fatalf("lastMaintenance=%v, want %v", got, clk.now)
	}

	// Same error instance (e.g. from one AckBatcher failure) is recorded once.
	shared := errors.New("connection reset")
	if !st.storeError(shared) {
		t.Fatal("first storeError should return true")
	}
	if st.storeError(shared) {
		t.Fatal("duplicate instance should return false")
	}
	if st.storeError(fmt.Errorf("wrapped: %w", shared)) {
		t.Fatal("wrapped shared cause should return false")
	}
	if st.issueCount() != 1 {
		t.Fatalf("issueCount=%d, want 1", st.issueCount())
	}

	// A new error with the same text aggregates count and updates timestamp.
	clk.now = clk.now.Add(5 * time.Second)
	if st.storeError(errors.New("connection reset")) {
		t.Fatal("repeated text should return false")
	}
	issues := st.snapshotIssues()
	if len(issues) != 1 || !strings.Contains(issues[0].Detail, "2 times") {
		t.Fatalf("expected aggregated count in issue detail, got %+v", issues)
	}

	// Ring buffer bounds issues to 100, dropping oldest.
	for i := range 120 {
		id := int64(i)
		st.issue(IssueLeaseLost, fmt.Sprintf("issue-%d", i), &id)
	}
	issues = st.snapshotIssues()
	if len(issues) != maxRunnerIssues {
		t.Fatalf("len(issues)=%d, want %d", len(issues), maxRunnerIssues)
	}
	if issues[0].Detail != "issue-20" || issues[99].Detail != "issue-119" {
		t.Fatalf("unexpected ring bounds: first=%q last=%q", issues[0].Detail, issues[99].Detail)
	}
}
