package redis

import (
	"fmt"
	"strconv"
	"time"

	"github.com/BonfireTrunk/bth4go/spi"
)

// claimPositions maps each field in claimFields to its index in a CLAIM reply entry.
var claimPositions = fieldPositions(claimFields, 4)

var claimEntrySize = 4 + len(claimFields)

// setByClaim names fields that the CLAIM script writes itself and omits from its reply.
var setByClaim = map[string]struct{}{
	fStateChanged: {},
	fRunner:       {},
	fLease:        {},
	fClaimedAt:    {},
}

// taskFields returns the non-null hash field/value pairs of a task. State, due, and
// stateChanged are omitted because the script sets them from the store clock; payload,
// steps, and failures live in separate keys.
func taskFields(t spi.TaskRecord) ([]string, error) {
	headers, err := spi.EncodeHeaders(t.Headers)
	if err != nil {
		return nil, spi.StoreWrap("encode headers", err)
	}
	f := make([]string, 0, 32)
	f = appendIntField(f, fRevision, t.Revision)
	f = appendIntField(f, fQueue, t.QueueID)
	f = appendIntField(f, fType, t.TypeID)
	f = appendIntField(f, fPayloadVersion, t.PayloadVersion)
	f = appendIntField(f, fAttempts, t.Attempts)
	f = appendIntField(f, fMaxAttempts, t.MaxAttempts)
	f = appendTimeField(f, fCreated, t.CreatedAt)
	f = appendIntPtrField(f, fRunner, t.RunnerID)
	f = appendTimeField(f, fLease, t.LeaseUntil)
	f = appendTimeField(f, fClaimedAt, t.ClaimedAt)
	f = appendStringPtrField(f, fAccount, t.Account)
	f = appendStringPtrField(f, fHeaders, headers)
	f = appendStringPtrField(f, fUniqueKey, t.UniqueKey)
	f = appendDurationField(f, fKeyKeep, t.KeyKeep)
	f = appendTimeField(f, fKeyUntil, t.KeyUntil)
	f = appendStringPtrField(f, fRetryPolicy, t.RetryPolicy)
	f = appendStringPtrField(f, fSchedule, t.ScheduleID)
	f = appendInt64PtrField(f, fRetryOf, t.RetryOf)
	f = appendTimeField(f, fStartBy, t.StartBy)
	f = appendDurationField(f, fMaxRunTime, t.MaxRunTime)
	f = appendTimeField(f, fCancelAt, t.CancelRequestedAt)
	f = appendStringPtrField(f, fCancelReason, t.CancelReason)
	f = appendStringPtrField(f, fProgress, t.Progress)
	return f, nil
}

type fieldLookup func(name string) (string, bool, error)

// fromHash decodes a task hash together with its side keys into a TaskRecord.
func fromHash(id int64, h map[string]string, encodedPayload, steps *string, failures []string) (spi.TaskRecord, error) {
	lookup := func(name string) (string, bool, error) {
		v, ok := h[name]
		return v, ok, nil
	}
	return readTask(id, lookup, encodedPayload, steps, failures)
}

// fromClaim decodes one entry of a CLAIM script reply into the leased TaskRecord.
// The entry layout is {id, payload, steps, {failure...}, then claimFields as stored before claim}.
func fromClaim(entry any, at, leaseUntil int64, runnerID int) (spi.TaskRecord, error) {
	return fromClaimWithPositions(entry, claimPositions, claimEntrySize, at, leaseUntil, runnerID)
}

func fromClaimWithFields(entry any, fields []string, at, leaseUntil int64, runnerID int) (spi.TaskRecord, error) {
	return fromClaimWithPositions(entry, fieldPositions(fields, 4), 4+len(fields), at, leaseUntil, runnerID)
}

func fromClaimWithPositions(entry any, positions map[string]int, size int, at, leaseUntil int64, runnerID int) (spi.TaskRecord, error) {
	e, ok := entry.([]any)
	if !ok || len(e) != size {
		return spi.TaskRecord{}, spi.StoreErrorf(
			"claim reply entry is not a list of %d values: %s",
			size,
			describeClaimValue(entry),
		)
	}
	idPtr, err := claimText(e[0], "id", "?")
	if err != nil {
		return spi.TaskRecord{}, err
	}
	if idPtr == nil {
		return spi.TaskRecord{}, spi.StoreErr("claim reply entry has a missing task id")
	}
	idText := *idPtr
	id, err := strconv.ParseInt(idText, 10, 64)
	if err != nil {
		return spi.TaskRecord{}, spi.StoreWrap("claim reply entry has a malformed task id "+idText, err)
	}

	stored := func(name string) (string, bool, error) {
		if pos, exists := positions[name]; exists {
			txt, err := claimText(e[pos], name, idText)
			if err != nil {
				return "", false, err
			}
			if txt == nil {
				return "", false, nil
			}
			return *txt, true, nil
		}
		if _, ok := setByClaim[name]; ok {
			return "", false, nil
		}
		panic("the claim reply does not carry the task field " + name + "; add it to claimFields")
	}

	payload, err := claimText(e[1], "payload", idText)
	if err != nil {
		return spi.TaskRecord{}, err
	}
	steps, err := claimText(e[2], "steps", idText)
	if err != nil {
		return spi.TaskRecord{}, err
	}
	failures, err := claimTexts(e[3], idText)
	if err != nil {
		return spi.TaskRecord{}, err
	}

	rec, err := readTask(id, stored, payload, steps, failures)
	if err != nil {
		return spi.TaskRecord{}, err
	}
	atTime := time.UnixMilli(at).UTC()
	caTime := atTime
	leaseTime := time.UnixMilli(leaseUntil).UTC()
	rid := runnerID
	rec.State = spi.StateLeased
	rec.StateChangedAt = &atTime
	rec.Revision++
	rec.Attempts++
	rec.ClaimedAt = &caTime
	rec.LeaseUntil = &leaseTime
	rec.RunnerID = &rid
	return rec, nil
}

func readTask(id int64, h fieldLookup, encodedPayload, steps *string, failures []string) (spi.TaskRecord, error) {
	unreadable := func(cause error) (spi.TaskRecord, error) {
		// The cause's message may quote the stored value, so keep it separate from the summary.
		return spi.TaskRecord{}, spi.UnreadableTask(id, fmt.Sprintf("task %d has a stored value that cannot be read", id), cause)
	}

	stateCode, storeErr, parseErr := readInt32Field(h, fState)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}
	state, err := spi.TaskStateFromCode(stateCode)
	if err != nil {
		return unreadable(err)
	}

	revision, storeErr, parseErr := readInt32Field(h, fRevision)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	queueID, storeErr, parseErr := readInt32Field(h, fQueue)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	typeID, storeErr, parseErr := readInt32Field(h, fType)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	payloadVersion, storeErr, parseErr := readInt32Field(h, fPayloadVersion)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	attempts, storeErr, parseErr := readInt32Field(h, fAttempts)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	maxAttempts, storeErr, parseErr := readInt32Field(h, fMaxAttempts)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	createdAt, storeErr, parseErr := readInstantField(h, fCreated)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	dueAt, storeErr, parseErr := readInstantField(h, fDue)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	stateChangedAt, storeErr, parseErr := readInstantField(h, fStateChanged)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	leased := state == spi.StateLeased
	var runnerID *int
	if leased || state.IsTerminal() {
		rawRunner, ok, err := h(fRunner)
		if err != nil {
			return spi.TaskRecord{}, err
		}
		if ok {
			n, err := strconv.ParseInt(rawRunner, 10, 32)
			if err != nil {
				return unreadable(err)
			}
			v := int(n)
			runnerID = &v
		}
	}

	var leaseUntil *time.Time
	if leased {
		leaseUntil, storeErr, parseErr = readInstantField(h, fLease)
		if storeErr != nil {
			return spi.TaskRecord{}, storeErr
		}
		if parseErr != nil {
			return unreadable(parseErr)
		}
	}

	claimedAt, storeErr, parseErr := readInstantField(h, fClaimedAt)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	account, err := readOptionalStringField(h, fAccount)
	if err != nil {
		return spi.TaskRecord{}, err
	}

	rawHeaders, hasHeaders, err := h(fHeaders)
	if err != nil {
		return spi.TaskRecord{}, err
	}
	var headers map[string]string
	if hasHeaders {
		headers, err = spi.DecodeHeaders(rawHeaders)
		if err != nil {
			return unreadable(err)
		}
	}

	uniqueKey, err := readOptionalStringField(h, fUniqueKey)
	if err != nil {
		return spi.TaskRecord{}, err
	}

	keyKeep, storeErr, parseErr := readDurationField(h, fKeyKeep)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	keyUntil, storeErr, parseErr := readInstantField(h, fKeyUntil)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	retryPolicy, err := readOptionalStringField(h, fRetryPolicy)
	if err != nil {
		return spi.TaskRecord{}, err
	}

	scheduleID, err := readOptionalStringField(h, fSchedule)
	if err != nil {
		return spi.TaskRecord{}, err
	}

	var retryOf *int64
	rawRetryOf, hasRetryOf, err := h(fRetryOf)
	if err != nil {
		return spi.TaskRecord{}, err
	}
	if hasRetryOf {
		n, err := strconv.ParseInt(rawRetryOf, 10, 64)
		if err != nil {
			return unreadable(err)
		}
		retryOf = &n
	}

	startBy, storeErr, parseErr := readInstantField(h, fStartBy)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	maxRunTime, storeErr, parseErr := readDurationField(h, fMaxRunTime)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	cancelRequestedAt, storeErr, parseErr := readInstantField(h, fCancelAt)
	if storeErr != nil {
		return spi.TaskRecord{}, storeErr
	}
	if parseErr != nil {
		return unreadable(parseErr)
	}

	cancelReason, err := readOptionalStringField(h, fCancelReason)
	if err != nil {
		return spi.TaskRecord{}, err
	}

	progress, err := readOptionalStringField(h, fProgress)
	if err != nil {
		return spi.TaskRecord{}, err
	}

	var decodedSteps map[string]spi.StepResult
	if steps != nil {
		decodedSteps, err = spi.DecodeSteps(*steps)
		if err != nil {
			return unreadable(err)
		}
	}

	var decodedFailures []spi.FailureInfo
	if len(failures) > 0 {
		decodedFailures = make([]spi.FailureInfo, len(failures))
		for i, raw := range failures {
			f, err := spi.DecodeFailure(raw)
			if err != nil {
				return unreadable(err)
			}
			decodedFailures[i] = f
		}
	}

	return spi.TaskRecord{
		ID:                id,
		Revision:          revision,
		QueueID:           queueID,
		TypeID:            typeID,
		PayloadVersion:    payloadVersion,
		State:             state,
		Attempts:          attempts,
		MaxAttempts:       maxAttempts,
		CreatedAt:         createdAt,
		DueAt:             dueAt,
		StateChangedAt:    stateChangedAt,
		EncodedPayload:    encodedPayload,
		RunnerID:          runnerID,
		LeaseUntil:        leaseUntil,
		ClaimedAt:         claimedAt,
		Account:           account,
		Headers:           headers,
		UniqueKey:         uniqueKey,
		KeyKeep:           keyKeep,
		KeyUntil:          keyUntil,
		RetryPolicy:       retryPolicy,
		ScheduleID:        scheduleID,
		RetryOf:           retryOf,
		StartBy:           startBy,
		MaxRunTime:        maxRunTime,
		CancelRequestedAt: cancelRequestedAt,
		CancelReason:      cancelReason,
		Progress:          progress,
		Steps:             decodedSteps,
		Failures:          decodedFailures,
	}, nil
}

// fieldPositions maps each field name to its index plus offset, panicking on duplicates.
func fieldPositions(fields []string, offset int) map[string]int {
	out := make(map[string]int, len(fields))
	for i, f := range fields {
		if _, dup := out[f]; dup {
			panic("field " + f + " is listed twice")
		}
		out[f] = offset + i
	}
	return out
}

func claimText(value any, what, id string) (*string, error) {
	if value == nil {
		return nil, nil
	}
	s, ok := value.(string)
	if !ok {
		return nil, spi.StoreErrorf("claim reply for task %s has a %T as %s, expected text", id, value, what)
	}
	return &s, nil
}

func claimTexts(value any, id string) ([]string, error) {
	if value == nil {
		return nil, nil
	}
	list, ok := value.([]any)
	if !ok {
		return nil, spi.StoreErrorf("claim reply for task %s has a %T as failures, expected a list", id, value)
	}
	if len(list) == 0 {
		return nil, nil
	}
	out := make([]string, len(list))
	for i, item := range list {
		txt, err := claimText(item, "a failure", id)
		if err != nil {
			return nil, err
		}
		if txt != nil {
			out[i] = *txt
		}
	}
	return out, nil
}

func describeClaimValue(v any) string {
	if v == nil {
		return "null"
	}
	if list, ok := v.([]any); ok {
		return fmt.Sprintf("%d values", len(list))
	}
	return fmt.Sprintf("%T", v)
}

func readInt32Field(h fieldLookup, name string) (int, error, error) {
	v, ok, err := h(name)
	if err != nil {
		return 0, err, nil
	}
	if !ok {
		return 0, nil, nil
	}
	n, err := strconv.ParseInt(v, 10, 32)
	if err != nil {
		return 0, nil, err
	}
	return int(n), nil, nil
}

func readInstantField(h fieldLookup, name string) (*time.Time, error, error) {
	v, ok, err := h(name)
	if err != nil {
		return nil, err, nil
	}
	if !ok {
		return nil, nil, nil
	}
	ms, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return nil, nil, err
	}
	t := time.UnixMilli(ms).UTC()
	return &t, nil, nil
}

func readDurationField(h fieldLookup, name string) (*time.Duration, error, error) {
	v, ok, err := h(name)
	if err != nil {
		return nil, err, nil
	}
	if !ok {
		return nil, nil, nil
	}
	ms, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return nil, nil, err
	}
	d := time.Duration(ms) * time.Millisecond
	return &d, nil, nil
}

func readOptionalStringField(h fieldLookup, name string) (*string, error) {
	v, ok, err := h(name)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	return &v, nil
}

func appendIntField(f []string, name string, v int) []string {
	return append(f, name, strconv.Itoa(v))
}

func appendIntPtrField(f []string, name string, v *int) []string {
	if v == nil {
		return f
	}
	return append(f, name, strconv.Itoa(*v))
}

func appendInt64PtrField(f []string, name string, v *int64) []string {
	if v == nil {
		return f
	}
	return append(f, name, strconv.FormatInt(*v, 10))
}

func appendStringPtrField(f []string, name string, v *string) []string {
	if v == nil {
		return f
	}
	return append(f, name, *v)
}

func appendTimeField(f []string, name string, v *time.Time) []string {
	if v == nil {
		return f
	}
	return append(f, name, strconv.FormatInt(v.UnixMilli(), 10))
}

func appendDurationField(f []string, name string, v *time.Duration) []string {
	if v == nil {
		return f
	}
	return append(f, name, strconv.FormatInt(v.Milliseconds(), 10))
}
