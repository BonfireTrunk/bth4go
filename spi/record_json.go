package spi

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/BonfireTrunk/bth4go/internal/jsonutil"
	"github.com/BonfireTrunk/bth4go/internal/storedtext"
	"github.com/BonfireTrunk/bth4go/internal/timeutil"
)

// EncodeHeaders encodes headers as a JSON object of strings, returning nil when empty.
func EncodeHeaders(headers map[string]string) (*string, error) {
	if len(headers) == 0 {
		return nil, nil
	}
	b, err := json.Marshal(headers)
	if err != nil {
		return nil, err
	}
	s := string(b)
	return &s, nil
}

// DecodeHeaders parses a JSON object of strings; returns nil for blank input.
func DecodeHeaders(text string) (map[string]string, error) {
	if storedtext.IsBlank(text) {
		return nil, nil
	}
	raw, err := jsonutil.ParseStrict(text)
	if err != nil {
		return nil, fmt.Errorf("headers: %w", err)
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("headers must be a JSON object")
	}
	out := make(map[string]string, len(obj))
	for k, v := range obj {
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("headers.%s must be a string", k)
		}
		out[k] = s
	}
	return out, nil
}

type wireStep struct {
	At     string  `json:"at"`
	Result *string `json:"result,omitempty"`
}

// EncodeSteps encodes completed steps as a JSON object of name to {at, result}, returning nil when empty.
func EncodeSteps(steps map[string]StepResult) (*string, error) {
	if len(steps) == 0 {
		return nil, nil
	}
	out := make(map[string]wireStep, len(steps))
	for name, step := range steps {
		out[name] = wireStep{
			At:     timeutil.FormatISOInstant(step.At),
			Result: step.Result,
		}
	}
	b, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	s := string(b)
	return &s, nil
}

// DecodeSteps parses a JSON object of step name to {at, result}; returns nil for blank input.
func DecodeSteps(text string) (map[string]StepResult, error) {
	if storedtext.IsBlank(text) {
		return nil, nil
	}
	raw, err := jsonutil.ParseStrict(text)
	if err != nil {
		return nil, fmt.Errorf("steps: %w", err)
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("steps must be a JSON object")
	}
	out := make(map[string]StepResult, len(obj))
	for name, v := range obj {
		where := "steps." + name
		m, ok := v.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%s must be a JSON object", where)
		}
		atStr, ok := m["at"].(string)
		if !ok {
			return nil, fmt.Errorf("%s.at must be a string", where)
		}
		at, err := timeutil.ParseISOInstant(atStr)
		if err != nil {
			return nil, fmt.Errorf("%s.at is not an ISO-8601 instant: %s: %w", where, atStr, err)
		}
		res, err := optionalString(m["result"], where+".result")
		if err != nil {
			return nil, err
		}
		out[name] = StepResult{At: at, Result: res}
	}
	return out, nil
}

type wireFailure struct {
	Attempt int     `json:"attempt"`
	At      *string `json:"at,omitempty"`
	Type    *string `json:"type,omitempty"`
	Message *string `json:"message,omitempty"`
	Stack   *string `json:"stack,omitempty"`
}

func toWireFailure(f FailureInfo) wireFailure {
	wf := wireFailure{
		Attempt: f.Attempt,
		Type:    f.Type,
		Message: f.Message,
		Stack:   f.Stack,
	}
	if f.At != nil {
		s := timeutil.FormatISOInstant(*f.At)
		wf.At = &s
	}
	return wf
}

// EncodeFailures encodes failures as a JSON array with unset fields omitted, returning nil when empty.
func EncodeFailures(failures []FailureInfo) (*string, error) {
	if len(failures) == 0 {
		return nil, nil
	}
	list := make([]wireFailure, len(failures))
	for i, f := range failures {
		list[i] = toWireFailure(f)
	}
	b, err := json.Marshal(list)
	if err != nil {
		return nil, err
	}
	s := string(b)
	return &s, nil
}

// EncodeFailure encodes a single failure object with unset fields omitted.
func EncodeFailure(f FailureInfo) (string, error) {
	b, err := json.Marshal(toWireFailure(f))
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// DecodeFailures parses a JSON array of failure objects; returns nil for blank input.
func DecodeFailures(text string) ([]FailureInfo, error) {
	if storedtext.IsBlank(text) {
		return nil, nil
	}
	raw, err := jsonutil.ParseStrict(text)
	if err != nil {
		return nil, fmt.Errorf("failures: %w", err)
	}
	arr, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("failures must be a JSON array")
	}
	out := make([]FailureInfo, len(arr))
	for i, v := range arr {
		f, err := decodeFailureValue(v, fmt.Sprintf("failures[%d]", i))
		if err != nil {
			return nil, err
		}
		out[i] = f
	}
	return out, nil
}

// DecodeFailure parses a single failure JSON object written by EncodeFailure.
func DecodeFailure(text string) (FailureInfo, error) {
	raw, err := jsonutil.ParseStrict(text)
	if err != nil {
		return FailureInfo{}, fmt.Errorf("failure: %w", err)
	}
	return decodeFailureValue(raw, "failure")
}

func decodeFailureValue(v any, where string) (FailureInfo, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return FailureInfo{}, fmt.Errorf("%s must be a JSON object", where)
	}
	num, ok := m["attempt"].(json.Number)
	if !ok {
		return FailureInfo{}, fmt.Errorf("%s.attempt must be an integer", where)
	}
	attempt, err := strconv.ParseInt(num.String(), 10, 64)
	if err != nil || attempt < 0 || attempt > math.MaxInt32 {
		return FailureInfo{}, fmt.Errorf("%s.attempt must be an integer", where)
	}
	var atPtr *time.Time
	if rawAt, exists := m["at"]; exists && rawAt != nil {
		s, ok := rawAt.(string)
		if !ok {
			return FailureInfo{}, fmt.Errorf("%s.at must be a string", where)
		}
		t, err := timeutil.ParseISOInstant(s)
		if err != nil {
			return FailureInfo{}, fmt.Errorf("%s.at is not an ISO-8601 instant: %s: %w", where, s, err)
		}
		atPtr = &t
	}
	typ, err := optionalString(m["type"], where+".type")
	if err != nil {
		return FailureInfo{}, err
	}
	msg, err := optionalString(m["message"], where+".message")
	if err != nil {
		return FailureInfo{}, err
	}
	stack, err := optionalString(m["stack"], where+".stack")
	if err != nil {
		return FailureInfo{}, err
	}
	return FailureInfo{
		Attempt: int(attempt),
		At:      atPtr,
		Type:    typ,
		Message: msg,
		Stack:   stack,
	}, nil
}

func optionalString(v any, where string) (*string, error) {
	if v == nil {
		return nil, nil
	}
	s, ok := v.(string)
	if !ok {
		return nil, fmt.Errorf("%s must be a string", where)
	}
	return &s, nil
}
