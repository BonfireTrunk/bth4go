package bth

import (
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/storedtext"
)

// Void is the payload type for tasks without a payload.
type Void struct{}

// PayloadCodec encodes and decodes a task type's payload without using JSONMapper.
type PayloadCodec[T any] interface {
	Encode(payload T) (string, error)
	Decode(data string) (T, error)
}

// JSONMapper marshals and unmarshals JSON payloads and step results.
type JSONMapper interface {
	Marshal(v any) (string, error)
	Unmarshal(data string, target any) error
}

type stdJSONMapper struct{}

func (stdJSONMapper) Marshal(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

func (stdJSONMapper) Unmarshal(data string, target any) error {
	return json.Unmarshal([]byte(data), target)
}

// DefaultJSONMapper returns a JSONMapper backed by the Go standard library encoding/json package.
func DefaultJSONMapper() JSONMapper {
	return stdJSONMapper{}
}

// AnyTaskType is the type-erased view of a TaskType[T] used by registries and requests.
type AnyTaskType interface {
	Name() string
	PayloadVersion() int
	HasPayload() bool
	HasCodec() bool
	CancelContext() bool
	encodeAny(codecs *Codecs, payload any) (*string, error)
	decodeAny(codecs *Codecs, data *string) (any, error)
	payloadType() reflect.Type
}

// TaskType identifies a kind of background task, its payload type, codec, and version.
type TaskType[T any] struct {
	name           string
	codec          PayloadCodec[T]
	payloadVersion int
	cancelContext  bool
	isVoid         bool
}

const maxTaskTypeNameLength = 128

func validateTaskTypeName(name string) error {
	if storedtext.IsBlank(name) || storedtext.UTF16Len(name) > maxTaskTypeNameLength {
		return btherr.Configurationf("task type name must be 1 to %d characters: %s", maxTaskTypeNameLength, name)
	}
	if !storedtext.Storable(name) {
		return btherr.Configuration("task type name contains U+0000")
	}
	return nil
}

// NewTaskType creates a TaskType[T] whose payload is encoded with JSONMapper.
func NewTaskType[T any](name string) (TaskType[T], error) {
	if err := validateTaskTypeName(name); err != nil {
		return TaskType[T]{}, err
	}
	var zero T
	isVoid := reflect.TypeOf(zero) == reflect.TypeFor[Void]()
	return TaskType[T]{
		name:           name,
		payloadVersion: 1,
		isVoid:         isVoid,
	}, nil
}

// MustTaskType calls NewTaskType and panics on invalid configuration.
func MustTaskType[T any](name string) TaskType[T] {
	tt, err := NewTaskType[T](name)
	if err != nil {
		panic(err)
	}
	return tt
}

// NewTaskTypeWithCodec creates a TaskType[T] using a custom PayloadCodec.
func NewTaskTypeWithCodec[T any](name string, codec PayloadCodec[T]) (TaskType[T], error) {
	if err := validateTaskTypeName(name); err != nil {
		return TaskType[T]{}, err
	}
	if codec == nil {
		return TaskType[T]{}, btherr.Configuration("codec cannot be nil")
	}
	return TaskType[T]{
		name:           name,
		codec:          codec,
		payloadVersion: 1,
	}, nil
}

// MustTaskTypeWithCodec calls NewTaskTypeWithCodec and panics on invalid configuration.
func MustTaskTypeWithCodec[T any](name string, codec PayloadCodec[T]) TaskType[T] {
	tt, err := NewTaskTypeWithCodec(name, codec)
	if err != nil {
		panic(err)
	}
	return tt
}

// NewVoidTaskType creates a TaskType[Void] for tasks without a payload.
func NewVoidTaskType(name string) (TaskType[Void], error) {
	return NewTaskType[Void](name)
}

// MustVoidTaskType calls NewVoidTaskType and panics on invalid configuration.
func MustVoidTaskType(name string) TaskType[Void] {
	return MustTaskType[Void](name)
}

// Name returns the task type name.
func (t TaskType[T]) Name() string { return t.name }

// PayloadVersion returns the payload schema version (at least 1).
func (t TaskType[T]) PayloadVersion() int { return t.payloadVersion }

// HasPayload reports whether tasks of this type carry a payload.
func (t TaskType[T]) HasPayload() bool { return !t.isVoid }

// HasCodec reports whether this type uses a custom PayloadCodec instead of JSONMapper.
func (t TaskType[T]) HasCodec() bool { return t.codec != nil }

// CancelContext reports whether cancellation, maxRunTime, or lease loss cancels the processor's context.
func (t TaskType[T]) CancelContext() bool { return t.cancelContext }

// WithPayloadVersion returns a copy of t with the given payload version (>= 1).
func (t TaskType[T]) WithPayloadVersion(version int) (TaskType[T], error) {
	if version < 1 {
		return TaskType[T]{}, btherr.Configuration("payloadVersion must be at least 1")
	}
	out := t
	out.payloadVersion = version
	return out, nil
}

// MustWithPayloadVersion calls WithPayloadVersion and panics on error.
func (t TaskType[T]) MustWithPayloadVersion(version int) TaskType[T] {
	out, err := t.WithPayloadVersion(version)
	if err != nil {
		panic(err)
	}
	return out
}

// WithCancelContext opts this task type into context cancellation when a cancel request arrives,
// maxRunTime is exceeded, or lease renewal reports lease loss.
func (t TaskType[T]) WithCancelContext() TaskType[T] {
	out := t
	out.cancelContext = true
	return out
}

// String returns the task type name.
func (t TaskType[T]) String() string { return t.name }

func (t TaskType[T]) payloadType() reflect.Type {
	return reflect.TypeFor[T]()
}

func (t TaskType[T]) encodeAny(codecs *Codecs, payload any) (*string, error) {
	if !t.HasPayload() {
		return nil, nil
	}
	var typed T
	if payload != nil {
		v, ok := payload.(T)
		if !ok {
			return nil, btherr.Data(fmt.Sprintf("payload type mismatch for %s: got %T", t.name, payload))
		}
		typed = v
	}
	var encoded string
	var err error
	if t.codec != nil {
		encoded, err = t.codec.Encode(typed)
	} else {
		if err := codecs.RequireMapper(); err != nil {
			return nil, err
		}
		encoded, err = codecs.mapper.Marshal(typed)
	}
	if err != nil {
		return nil, btherr.DataWrap("encode payload for "+t.name, err)
	}
	if !storedtext.Storable(encoded) {
		return nil, btherr.Validation("payload contains U+0000")
	}
	if len(encoded) > MaxPayloadBytes {
		return nil, btherr.Validationf("encoded payload exceeds %d bytes", MaxPayloadBytes)
	}
	return new(encoded), nil
}

func (t TaskType[T]) decodeAny(codecs *Codecs, data *string) (any, error) {
	var zero T
	if !t.HasPayload() {
		return zero, nil
	}
	if data == nil {
		return zero, btherr.Data("missing payload for " + t.name)
	}
	if t.codec != nil {
		v, err := t.codec.Decode(*data)
		if err != nil {
			return zero, btherr.DataWrap("decode payload for "+t.name, err)
		}
		return v, nil
	}
	if err := codecs.RequireMapper(); err != nil {
		return zero, err
	}
	var out T
	if err := codecs.mapper.Unmarshal(*data, &out); err != nil {
		return zero, btherr.DataWrap("decode payload for "+t.name, err)
	}
	return out, nil
}

// Codecs encodes and decodes payloads and step results using the configured JSONMapper.
type Codecs struct {
	mapper JSONMapper
}

// NewCodecs builds a Codecs helper backed by mapper (may be nil).
func NewCodecs(mapper JSONMapper) *Codecs {
	return &Codecs{mapper: mapper}
}

// HasMapper reports whether a JSONMapper is configured.
func (c *Codecs) HasMapper() bool { return c != nil && c.mapper != nil }

// RequireMapper returns a ConfigurationError when no JSONMapper is configured.
func (c *Codecs) RequireMapper() error {
	if !c.HasMapper() {
		return btherr.Configuration("no JSONMapper configured")
	}
	return nil
}

// Encode encodes a typed payload according to taskType.
func Encode[T any](c *Codecs, taskType TaskType[T], payload T) (*string, error) {
	return taskType.encodeAny(c, payload)
}

// Decode decodes an encoded payload according to taskType.
func Decode[T any](c *Codecs, taskType TaskType[T], data *string) (T, error) {
	v, err := taskType.decodeAny(c, data)
	if err != nil {
		var zero T
		return zero, err
	}
	return v.(T), nil
}

// EncodeStep encodes a step result with the JSONMapper.
func (c *Codecs) EncodeStep(result any) (*string, error) {
	if result == nil {
		return nil, nil
	}
	if err := c.RequireMapper(); err != nil {
		return nil, err
	}
	s, err := c.mapper.Marshal(result)
	if err != nil {
		return nil, btherr.DataWrap("encode step result", err)
	}
	return &s, nil
}

// DecodeStep decodes a stored step result into target.
func (c *Codecs) DecodeStep(encoded *string, target any) error {
	if encoded == nil {
		return nil
	}
	if err := c.RequireMapper(); err != nil {
		return err
	}
	if err := c.mapper.Unmarshal(*encoded, target); err != nil {
		return btherr.DataWrap("decode step result", err)
	}
	return nil
}
