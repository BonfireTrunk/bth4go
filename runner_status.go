package bth

import (
	"container/list"
	"fmt"
	"sync"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/timeutil"
)

const maxRunnerIssues = 100

type storeErrorEntry struct {
	text  string
	issue *Issue
	count int
}

// runnerStatus tracks per-runner timestamps and a bounded ring of the last 100 operational issues.
type runnerStatus struct {
	clock Clock

	mu                sync.Mutex
	issues            []*Issue
	lastClaimAt       *time.Time
	lastMaintenanceAt *time.Time
	lastStoreErrorAt  *time.Time
	lastStoreError    *string
	lastRecorded      error
	storeErrorMap     map[string]*list.Element
	storeErrorLRU     *list.List
}

func newRunnerStatus(clock Clock) *runnerStatus {
	if clock == nil {
		clock = SystemClock()
	}
	return &runnerStatus{
		clock:         clock,
		storeErrorMap: make(map[string]*list.Element),
		storeErrorLRU: list.New(),
	}
}

func (s *runnerStatus) claimed() {
	now := s.clock.Now().UTC()
	s.mu.Lock()
	s.lastClaimAt = &now
	s.mu.Unlock()
}

func (s *runnerStatus) maintained() {
	now := s.clock.Now().UTC()
	s.mu.Lock()
	s.lastMaintenanceAt = &now
	s.mu.Unlock()
}

// storeError records a store failure and deduplicates identical consecutive or repeated error texts.
// It returns true when this error is newly recorded rather than a repeat of an earlier one.
func (s *runnerStatus) storeError(err error) bool {
	if err == nil {
		return false
	}
	now := s.clock.Now().UTC()
	text := err.Error()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.lastStoreErrorAt = &now
	s.lastStoreError = &text

	if sameErrorInstance(err, s.lastRecorded) {
		return false
	}
	s.lastRecorded = err

	if el, ok := s.storeErrorMap[text]; ok {
		entry := el.Value.(*storeErrorEntry)
		s.removeIssueLocked(entry.issue)
		entry.count++
		updated := &Issue{
			At:     now,
			Kind:   IssueStoreError,
			Detail: fmt.Sprintf("%s (%d times, latest at %s)", text, entry.count, timeutil.FormatISOInstant(now)),
		}
		entry.issue = updated
		s.storeErrorLRU.MoveToFront(el)
		s.appendLocked(updated)
		return false
	}

	iss := &Issue{
		At:     now,
		Kind:   IssueStoreError,
		Detail: text,
	}
	el := s.storeErrorLRU.PushFront(&storeErrorEntry{text: text, issue: iss, count: 1})
	s.storeErrorMap[text] = el
	if s.storeErrorLRU.Len() > maxRunnerIssues {
		back := s.storeErrorLRU.Back()
		if back != nil {
			s.storeErrorLRU.Remove(back)
			delete(s.storeErrorMap, back.Value.(*storeErrorEntry).text)
		}
	}
	s.appendLocked(iss)
	return true
}

func sameErrorInstance(err, last error) bool {
	if err == nil || last == nil {
		return false
	}
	if safeErrorEq(err, last) {
		return true
	}
	cause := unwrapSingle(err)
	if cause == nil {
		return false
	}
	if safeErrorEq(cause, last) {
		return true
	}
	lastCause := unwrapSingle(last)
	return lastCause != nil && safeErrorEq(cause, lastCause)
}

// safeErrorEq compares two errors for identity without panicking on uncomparable error types.
func safeErrorEq(a, b error) (equal bool) {
	defer func() {
		if recover() != nil {
			equal = false
		}
	}()
	return a == b
}

func (s *runnerStatus) issue(kind IssueKind, detail string, taskID *int64) {
	now := s.clock.Now().UTC()
	iss := &Issue{
		At:     now,
		Kind:   kind,
		Detail: detail,
		TaskID: cloneInt64Ptr(taskID),
	}
	s.mu.Lock()
	s.appendLocked(iss)
	s.mu.Unlock()
}

func (s *runnerStatus) appendLocked(iss *Issue) {
	if len(s.issues) == maxRunnerIssues {
		copy(s.issues, s.issues[1:])
		s.issues[maxRunnerIssues-1] = iss
		return
	}
	s.issues = append(s.issues, iss)
}

func (s *runnerStatus) removeIssueLocked(target *Issue) {
	for i, iss := range s.issues {
		if iss == target {
			s.issues = append(s.issues[:i], s.issues[i+1:]...)
			return
		}
	}
}

func (s *runnerStatus) snapshotIssues() []Issue {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.issues) == 0 {
		return []Issue{}
	}
	out := make([]Issue, len(s.issues))
	for i, iss := range s.issues {
		out[i] = Issue{
			At:     iss.At,
			Kind:   iss.Kind,
			Detail: iss.Detail,
			TaskID: cloneInt64Ptr(iss.TaskID),
		}
	}
	return out
}

func (s *runnerStatus) issueCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.issues)
}

func (s *runnerStatus) lastClaim() *time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneTimePtr(s.lastClaimAt)
}

func (s *runnerStatus) lastMaintenance() *time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneTimePtr(s.lastMaintenanceAt)
}

func (s *runnerStatus) lastErrorAt() *time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneTimePtr(s.lastStoreErrorAt)
}

func (s *runnerStatus) lastErrorText() *string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneStrPtr(s.lastStoreError)
}
