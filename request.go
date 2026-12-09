package bth

import (
	"context"
	"fmt"
	"maps"
	"math"
	"strings"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/storedtext"
	"github.com/BonfireTrunk/bth4go/internal/timeutil"
)

const (
	// MaxAttempts is the largest allowed maxAttempts value (Short.MAX_VALUE).
	MaxAttempts = math.MaxInt16
	// MaxRunTime is the longest allowed maxRunTime (~24.8 days, MaxInt32 ms).
	MaxRunTime = timeutil.MaxRunTime
	// MaxUniqueKeyLength is the maximum length of a unique key in UTF-16 code units.
	MaxUniqueKeyLength = 256
	// MaxAccountLength is the maximum length of an account label in UTF-16 code units.
	MaxAccountLength = 128
	// MaxRetryPolicyLength is the maximum length of a retry policy name.
	MaxRetryPolicyLength = 64
	// MaxHeadersBytes is the maximum combined UTF-8 byte length of task headers.
	MaxHeadersBytes = 8 * 1024
	// MaxPayloadBytes is the maximum UTF-8 byte length of an encoded payload.
	MaxPayloadBytes = 256 * 1024
	// MaxTimeFromNow is the furthest instant or duration accepted by stores (36,525 days).
	MaxTimeFromNow = timeutil.MaxTimeFromNow
)

// Uniqueness specifies how long a task holds its unique key.
type Uniqueness struct {
	keepAfterDone *time.Duration
}

// UntilDone releases the unique key as soon as the task reaches a terminal state.
func UntilDone() Uniqueness { return Uniqueness{} }

// KeepAfterDone retains the unique key for d after the task reaches a terminal state.
func KeepAfterDone(d time.Duration) (Uniqueness, error) {
	if d < time.Millisecond || d > MaxTimeFromNow {
		return Uniqueness{}, btherr.Validationf("keepAfterDone must be at least 1ms and at most %s", timeutil.FormatISODuration(MaxTimeFromNow))
	}
	ms := timeutil.TruncateDurationMillis(d)
	return Uniqueness{keepAfterDone: &ms}, nil
}

// MustKeepAfterDone calls KeepAfterDone and panics on invalid duration.
func MustKeepAfterDone(d time.Duration) Uniqueness {
	u, err := KeepAfterDone(d)
	if err != nil {
		panic(err)
	}
	return u
}

// Duration returns the post-completion keep window, or nil for UntilDone.
func (u Uniqueness) Duration() *time.Duration {
	if u.keepAfterDone == nil {
		return nil
	}
	d := *u.keepAfterDone
	return &d
}

// RequireMaxRunTime validates maxRunTime (nil means unset).
func RequireMaxRunTime(maxRunTime *time.Duration) error {
	if maxRunTime == nil {
		return nil
	}
	if *maxRunTime < time.Millisecond || *maxRunTime > MaxRunTime {
		return btherr.Validationf("maxRunTime must be at least 1ms and at most %s", timeutil.FormatISODuration(MaxRunTime))
	}
	return nil
}

// RequireUniqueKey validates a unique key string.
func RequireUniqueKey(key string) error {
	if storedtext.IsBlank(key) || storedtext.UTF16Len(key) > MaxUniqueKeyLength {
		return btherr.Validationf("uniqueKey must be 1 to %d characters", MaxUniqueKeyLength)
	}
	return storedtext.Require("uniqueKey", key)
}

// RequireAccount validates an optional account string.
func RequireAccount(account *string) error {
	if account == nil {
		return nil
	}
	if storedtext.UTF16Len(*account) > MaxAccountLength {
		return btherr.Validationf("account longer than %d", MaxAccountLength)
	}
	return storedtext.Require("account", *account)
}

func isRetryPolicyName(name string) bool {
	return !storedtext.IsBlank(name) && storedtext.UTF16Len(name) <= MaxRetryPolicyLength && storedtext.Storable(name)
}

// TaskRequest is an immutable enqueue request created via RequestBuilder.
type TaskRequest struct {
	taskType    AnyTaskType
	payload     any
	queue       *string
	account     *string
	at          *time.Time
	delay       *time.Duration
	uniqueKey   *string
	uniqueness  Uniqueness
	maxAttempts *int
	headers     map[string]string
	startBy     *time.Time
	maxRunTime  *time.Duration
	retryPolicy *string
	id          *int64
}

// Type returns the task type of this request.
func (r *TaskRequest) Type() AnyTaskType { return r.taskType }

// Payload returns the unencoded payload value.
func (r *TaskRequest) Payload() any { return r.payload }

// Queue returns the target queue name, or nil for the default queue.
func (r *TaskRequest) Queue() *string { return cloneStrPtr(r.queue) }

// Account returns the optional account label.
func (r *TaskRequest) Account() *string { return cloneStrPtr(r.account) }

// At returns the absolute run time, or nil.
func (r *TaskRequest) At() *time.Time { return cloneTimePtr(r.at) }

// Delay returns the relative run delay, or nil.
func (r *TaskRequest) Delay() *time.Duration { return cloneDurPtr(r.delay) }

// UniqueKey returns the optional unique key.
func (r *TaskRequest) UniqueKey() *string { return cloneStrPtr(r.uniqueKey) }

// Uniqueness returns the unique key retention mode.
func (r *TaskRequest) Uniqueness() Uniqueness { return r.uniqueness }

// MaxAttempts returns the per-request attempt cap, or nil for the client default.
func (r *TaskRequest) MaxAttempts() *int { return cloneIntPtr(r.maxAttempts) }

// Headers returns a copy of the request headers.
func (r *TaskRequest) Headers() map[string]string {
	if len(r.headers) == 0 {
		return nil
	}
	return maps.Clone(r.headers)
}

// StartBy returns the start-by deadline, or nil.
func (r *TaskRequest) StartBy() *time.Time { return cloneTimePtr(r.startBy) }

// MaxRunTime returns the per-attempt run-time limit, or nil.
func (r *TaskRequest) MaxRunTime() *time.Duration { return cloneDurPtr(r.maxRunTime) }

// RetryPolicy returns the named retry policy, or nil.
func (r *TaskRequest) RetryPolicy() *string { return cloneStrPtr(r.retryPolicy) }

// ID returns the caller-allocated ID, or nil when the client should allocate one.
func (r *TaskRequest) ID() *int64 { return cloneInt64Ptr(r.id) }

// WithID returns a shallow copy of r carrying a caller-allocated positive ID.
func (r *TaskRequest) WithID(id int64) (*TaskRequest, error) {
	if id <= 0 {
		return nil, btherr.Validation("id must be positive")
	}
	cp := *r
	cp.id = &id
	return &cp, nil
}

// RequestBuilder constructs a validated TaskRequest.
type RequestBuilder[T any] struct {
	req TaskRequest
	err error
}

// NewRequest starts building a TaskRequest for taskType and payload.
func NewRequest[T any](taskType TaskType[T], payload T) *RequestBuilder[T] {
	b := &RequestBuilder[T]{
		req: TaskRequest{
			taskType:   taskType,
			payload:    payload,
			uniqueness: UntilDone(),
		},
	}
	if taskType.Name() == "" {
		b.err = btherr.Validation("type is required")
	}
	return b
}

// NewVoidRequest starts building a TaskRequest for a payload-free task type.
func NewVoidRequest(taskType TaskType[Void]) *RequestBuilder[Void] {
	return NewRequest(taskType, Void{})
}

func (b *RequestBuilder[T]) setErr(err error) {
	if b.err == nil && err != nil {
		b.err = err
	}
}

// Queue sets the target queue name.
func (b *RequestBuilder[T]) Queue(queue string) *RequestBuilder[T] {
	b.req.queue = &queue
	return b
}

// Account sets an application account label (at most 128 chars, no U+0000).
func (b *RequestBuilder[T]) Account(account string) *RequestBuilder[T] {
	b.setErr(RequireAccount(&account))
	b.req.account = &account
	return b
}

// At schedules the task to run at an absolute instant (clears any Delay).
func (b *RequestBuilder[T]) At(at time.Time) *RequestBuilder[T] {
	t := at.UTC()
	b.req.at = &t
	b.req.delay = nil
	return b
}

// Delay schedules the task to run after a non-negative delay (clears any At).
func (b *RequestBuilder[T]) Delay(delay time.Duration) *RequestBuilder[T] {
	if delay < 0 {
		b.setErr(btherr.Validation("delay cannot be negative"))
	} else {
		b.setErr(timeutil.RequireDuration("delay", delay))
	}
	b.req.delay = &delay
	b.req.at = nil
	return b
}

// UniqueKey sets an until-done unique key.
func (b *RequestBuilder[T]) UniqueKey(key string) *RequestBuilder[T] {
	return b.UniqueKeyWith(key, UntilDone())
}

// UniqueKeyWith sets a unique key with explicit Uniqueness retention.
func (b *RequestBuilder[T]) UniqueKeyWith(key string, uniqueness Uniqueness) *RequestBuilder[T] {
	b.setErr(RequireUniqueKey(key))
	if strings.HasPrefix(key, overlapKeyPrefix) {
		b.setErr(btherr.Validationf("uniqueKey cannot start with %q", overlapKeyPrefix))
	}
	b.req.uniqueKey = &key
	b.req.uniqueness = uniqueness
	return b
}

// MaxAttempts overrides the client's default maxAttempts (1..32767).
func (b *RequestBuilder[T]) MaxAttempts(n int) *RequestBuilder[T] {
	if n < 1 || n > MaxAttempts {
		b.setErr(btherr.Validationf("maxAttempts must be between 1 and %d", MaxAttempts))
	}
	b.req.maxAttempts = &n
	return b
}

// Header adds a key/value header to the request.
func (b *RequestBuilder[T]) Header(name, value string) *RequestBuilder[T] {
	if storedtext.IsBlank(name) {
		b.setErr(btherr.Validation("header name is required"))
	}
	b.setErr(storedtext.Require("header name", name))
	b.setErr(storedtext.Require("header value", value))
	if b.req.headers == nil {
		b.req.headers = make(map[string]string)
	}
	b.req.headers[name] = value
	return b
}

// Headers adds all entries from h to the request headers.
func (b *RequestBuilder[T]) Headers(h map[string]string) *RequestBuilder[T] {
	for k, v := range h {
		b.Header(k, v)
	}
	return b
}

// StartBy sets the deadline after which an unstarted task expires.
func (b *RequestBuilder[T]) StartBy(deadline time.Time) *RequestBuilder[T] {
	t := deadline.UTC()
	b.req.startBy = &t
	return b
}

// MaxRunTime sets the maximum duration one attempt may run.
func (b *RequestBuilder[T]) MaxRunTime(d time.Duration) *RequestBuilder[T] {
	b.setErr(RequireMaxRunTime(&d))
	b.req.maxRunTime = &d
	return b
}

// RetryPolicy selects a named retry policy registered on runners.
func (b *RequestBuilder[T]) RetryPolicy(name string) *RequestBuilder[T] {
	if !isRetryPolicyName(name) {
		b.setErr(btherr.Validationf("retryPolicy must be 1 to %d characters without U+0000", MaxRetryPolicyLength))
	}
	b.req.retryPolicy = &name
	return b
}

// ID sets a caller-allocated positive task ID from TaskClient.NextID.
func (b *RequestBuilder[T]) ID(id int64) *RequestBuilder[T] {
	if id <= 0 {
		b.setErr(btherr.Validation("id must be positive"))
	}
	b.req.id = &id
	return b
}

// Build validates and returns the immutable TaskRequest.
func (b *RequestBuilder[T]) Build() (*TaskRequest, error) {
	if b.err != nil {
		return nil, b.err
	}
	cp := b.req
	if len(b.req.headers) > 0 {
		cp.headers = maps.Clone(b.req.headers)
	}
	return &cp, nil
}

// MustBuild calls Build and panics on validation error.
func (b *RequestBuilder[T]) MustBuild() *TaskRequest {
	r, err := b.Build()
	if err != nil {
		panic(err)
	}
	return r
}

// RequestOption configures a TaskRequest built with Request, VoidRequest, Enqueue, or EnqueueVoid.
type RequestOption func(*TaskRequest) error

// Request constructs and validates a TaskRequest using idiomatic Go functional options.
func Request[T any](taskType TaskType[T], payload T, opts ...RequestOption) (*TaskRequest, error) {
	if taskType.Name() == "" {
		return nil, btherr.Validation("type is required")
	}
	req := &TaskRequest{
		taskType:   taskType,
		payload:    payload,
		uniqueness: UntilDone(),
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(req); err != nil {
			return nil, err
		}
	}
	return req, nil
}

// VoidRequest constructs and validates a payload-free TaskRequest using functional options.
func VoidRequest(taskType TaskType[Void], opts ...RequestOption) (*TaskRequest, error) {
	return Request(taskType, Void{}, opts...)
}

// Enqueue builds a typed TaskRequest with opts and enqueues it on client in one call.
func Enqueue[T any](ctx context.Context, client *TaskClient, taskType TaskType[T], payload T, opts ...RequestOption) (EnqueueResult, error) {
	if client == nil {
		return EnqueueResult{}, btherr.Validation("client is required")
	}
	req, err := Request(taskType, payload, opts...)
	if err != nil {
		return EnqueueResult{}, err
	}
	return client.Enqueue(ctx, req)
}

// EnqueueVoid builds a payload-free TaskRequest with opts and enqueues it on client in one call.
func EnqueueVoid(ctx context.Context, client *TaskClient, taskType TaskType[Void], opts ...RequestOption) (EnqueueResult, error) {
	return Enqueue(ctx, client, taskType, Void{}, opts...)
}

// WithTaskQueue sets the target queue name on a TaskRequest.
func WithTaskQueue(queue string) RequestOption {
	return func(r *TaskRequest) error {
		r.queue = &queue
		return nil
	}
}

// WithAccount sets an application account label (at most 128 chars, no U+0000) on a TaskRequest.
func WithAccount(account string) RequestOption {
	return func(r *TaskRequest) error {
		if err := RequireAccount(&account); err != nil {
			return err
		}
		r.account = &account
		return nil
	}
}

// WithRunAt schedules the task to run at an absolute instant (clears any delay).
func WithRunAt(at time.Time) RequestOption {
	return func(r *TaskRequest) error {
		t := at.UTC()
		r.at = &t
		r.delay = nil
		return nil
	}
}

// WithDelay schedules the task to run after a non-negative delay (clears any absolute run time).
func WithDelay(delay time.Duration) RequestOption {
	return func(r *TaskRequest) error {
		if delay < 0 {
			return btherr.Validation("delay cannot be negative")
		}
		if err := timeutil.RequireDuration("delay", delay); err != nil {
			return err
		}
		r.delay = &delay
		r.at = nil
		return nil
	}
}

// WithUniqueKey sets an until-done deduplication key on a TaskRequest.
func WithUniqueKey(key string) RequestOption {
	return func(r *TaskRequest) error {
		if err := RequireUniqueKey(key); err != nil {
			return err
		}
		if strings.HasPrefix(key, overlapKeyPrefix) {
			return btherr.Validationf("uniqueKey cannot start with %q", overlapKeyPrefix)
		}
		r.uniqueKey = &key
		r.uniqueness = UntilDone()
		return nil
	}
}

// WithUniqueKeyKeep sets a deduplication key retained for keepAfterDone after completion.
func WithUniqueKeyKeep(key string, keepAfterDone time.Duration) RequestOption {
	return func(r *TaskRequest) error {
		if err := RequireUniqueKey(key); err != nil {
			return err
		}
		if strings.HasPrefix(key, overlapKeyPrefix) {
			return btherr.Validationf("uniqueKey cannot start with %q", overlapKeyPrefix)
		}
		u, err := KeepAfterDone(keepAfterDone)
		if err != nil {
			return err
		}
		r.uniqueKey = &key
		r.uniqueness = u
		return nil
	}
}

// WithMaxAttempts overrides the client's default maxAttempts (1..32767) on a TaskRequest.
func WithMaxAttempts(n int) RequestOption {
	return func(r *TaskRequest) error {
		if n < 1 || n > MaxAttempts {
			return btherr.Validationf("maxAttempts must be between 1 and %d", MaxAttempts)
		}
		r.maxAttempts = &n
		return nil
	}
}

// WithHeader adds one header key/value pair to a TaskRequest.
func WithHeader(name, value string) RequestOption {
	return func(r *TaskRequest) error {
		if storedtext.IsBlank(name) {
			return btherr.Validation("header name is required")
		}
		if err := storedtext.Require("header name", name); err != nil {
			return err
		}
		if err := storedtext.Require("header value", value); err != nil {
			return err
		}
		if r.headers == nil {
			r.headers = make(map[string]string)
		}
		r.headers[name] = value
		return nil
	}
}

// WithHeaders adds all entries from headers to a TaskRequest.
func WithHeaders(headers map[string]string) RequestOption {
	return func(r *TaskRequest) error {
		for k, v := range headers {
			if err := WithHeader(k, v)(r); err != nil {
				return err
			}
		}
		return nil
	}
}

// WithStartBy sets the deadline after which an unstarted task expires.
func WithStartBy(deadline time.Time) RequestOption {
	return func(r *TaskRequest) error {
		t := deadline.UTC()
		r.startBy = &t
		return nil
	}
}

// WithMaxRunTime sets the maximum duration one attempt may run.
func WithMaxRunTime(d time.Duration) RequestOption {
	return func(r *TaskRequest) error {
		if err := RequireMaxRunTime(&d); err != nil {
			return err
		}
		r.maxRunTime = &d
		return nil
	}
}

// WithTaskRetryPolicy selects a named retry policy registered on runners.
func WithTaskRetryPolicy(name string) RequestOption {
	return func(r *TaskRequest) error {
		if !isRetryPolicyName(name) {
			return btherr.Validationf("retryPolicy must be 1 to %d characters without U+0000", MaxRetryPolicyLength)
		}
		r.retryPolicy = &name
		return nil
	}
}

// WithTaskID attaches a caller-allocated positive task ID from TaskClient.NextID.
func WithTaskID(id int64) RequestOption {
	return func(r *TaskRequest) error {
		if id <= 0 {
			return btherr.Validation("id must be positive")
		}
		r.id = &id
		return nil
	}
}

// EnqueueResult is the answer of TaskClient.Enqueue and TaskClient.EnqueueAll.
type EnqueueResult struct {
	// Duplicate is true when another task holds the request's unique key.
	Duplicate bool
	// ID is the stored task ID when Duplicate is false, or the existing holder's ID when Duplicate is true.
	ID int64
	// Created is true when this call stored the task (false on an idempotent caller-ID resend or Duplicate).
	Created bool
}

// AcceptedResult constructs a non-duplicate EnqueueResult.
func AcceptedResult(id int64, created bool) EnqueueResult {
	return EnqueueResult{ID: id, Created: created}
}

// DuplicateResult constructs a duplicate-key EnqueueResult naming existingID.
func DuplicateResult(existingID int64) EnqueueResult {
	return EnqueueResult{Duplicate: true, ID: existingID}
}

// EnqueueFailedError reports an enqueue or batch enqueue that could not complete.
type EnqueueFailedError struct {
	ids       []int64
	settled   []EnqueueResult
	notStored map[int]bool
	cause     error
}

// NewEnqueueFailedError constructs an EnqueueFailedError.
func NewEnqueueFailedError(ids []int64, settled []EnqueueResult, notStored map[int]bool, cause error) (*EnqueueFailedError, error) {
	if len(settled) > len(ids) {
		return nil, btherr.Validation("more settled results than ids")
	}
	idsCopy := make([]int64, len(ids))
	copy(idsCopy, ids)
	settledCopy := make([]EnqueueResult, len(settled))
	copy(settledCopy, settled)
	nsCopy := make(map[int]bool, len(notStored))
	for k, v := range notStored {
		if v {
			nsCopy[k] = true
		}
	}
	return &EnqueueFailedError{
		ids:       idsCopy,
		settled:   settledCopy,
		notStored: nsCopy,
		cause:     cause,
	}, nil
}

func (e *EnqueueFailedError) Error() string {
	start := ""
	if len(e.ids) > 0 {
		start = fmt.Sprintf(" starting at %d", e.ids[0])
	}
	causeMsg := ""
	if e.cause != nil {
		causeMsg = e.cause.Error()
	}
	return fmt.Sprintf("enqueue of %d task(s)%s failed: %s", len(e.ids), start, causeMsg)
}

func (e *EnqueueFailedError) Unwrap() error { return e.cause }

// ID returns the first assigned task ID and true, or (0, false) when nothing was assigned/written.
func (e *EnqueueFailedError) ID() (int64, bool) {
	if len(e.ids) == 0 {
		return 0, false
	}
	return e.ids[0], true
}

// IDs returns a copy of every request's last assigned ID in request order (empty if nothing was written).
func (e *EnqueueFailedError) IDs() []int64 {
	out := make([]int64, len(e.ids))
	copy(out, e.ids)
	return out
}

// Settled returns the results of completed chunks before the failure, in request order.
func (e *EnqueueFailedError) Settled() []EnqueueResult {
	out := make([]EnqueueResult, len(e.settled))
	copy(out, e.settled)
	return out
}

// StoredCount returns len(Settled()), the index of the first unsettled request.
func (e *EnqueueFailedError) StoredCount() int { return len(e.settled) }

// NotStored returns zero-based positions of generated-ID requests known not to have been written.
func (e *EnqueueFailedError) NotStored() map[int]bool {
	out := make(map[int]bool, len(e.notStored))
	maps.Copy(out, e.notStored)
	return out
}

// RetryRequests prepares the unsettled suffix of requests for safe idempotent retry.
func (e *EnqueueFailedError) RetryRequests(requests []*TaskRequest) ([]*TaskRequest, error) {
	if len(e.ids) == 0 {
		out := make([]*TaskRequest, len(requests))
		copy(out, requests)
		return out, nil
	}
	if len(requests) != len(e.ids) {
		return nil, btherr.Validation("requests must have the same size and order as the failed batch")
	}
	out := make([]*TaskRequest, 0, len(requests)-len(e.settled))
	for i := len(e.settled); i < len(requests); i++ {
		req := requests[i]
		if e.notStored[i] {
			out = append(out, req)
		} else {
			withID, err := req.WithID(e.ids[i])
			if err != nil {
				return nil, err
			}
			out = append(out, withID)
		}
	}
	return out, nil
}

func cloneStrPtr(p *string) *string {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneTimePtr(p *time.Time) *time.Time {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneDurPtr(p *time.Duration) *time.Duration {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneIntPtr(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
