package bth

import (
	"context"
	"slices"
	"sync"

	"github.com/BonfireTrunk/bth4go/internal/btherr"
)

// ProcessorFunc executes one task attempt for payload type T.
type ProcessorFunc[T any] func(ctx context.Context, tc *TaskContext, payload T) error

type registration struct {
	taskType AnyTaskType
	run      func(ctx context.Context, tc *TaskContext, codecs *Codecs, encoded *string) error
}

// ProcessorRegistry maps task type names to their processors.
// Register all processors before starting the runner; once frozen, further registration fails.
type ProcessorRegistry struct {
	mu            sync.RWMutex
	registrations map[string]*registration
	frozen        bool
}

// NewProcessorRegistry returns an empty, unfrozen ProcessorRegistry.
func NewProcessorRegistry() *ProcessorRegistry {
	return &ProcessorRegistry{
		registrations: make(map[string]*registration),
	}
}

// Register binds taskType to fn in reg. Returns a ConfigurationError if reg is nil, frozen,
// fn is nil, taskType is invalid, or taskType.Name() is already registered.
func Register[T any](reg *ProcessorRegistry, tt TaskType[T], fn ProcessorFunc[T]) error {
	if reg == nil || tt.Name() == "" || fn == nil {
		return btherr.Configuration("registry, task type, and processor are required")
	}
	reg.mu.Lock()
	defer reg.mu.Unlock()
	if reg.frozen {
		return btherr.Configuration("the runner is started; register processors before Start")
	}
	if _, exists := reg.registrations[tt.Name()]; exists {
		return btherr.Configurationf("a processor for task type %s is already registered", tt.Name())
	}
	reg.registrations[tt.Name()] = &registration{
		taskType: tt,
		run: func(ctx context.Context, tc *TaskContext, codecs *Codecs, encoded *string) error {
			payload, err := Decode(codecs, tt, encoded)
			if err != nil {
				return err
			}
			return fn(ctx, tc, payload)
		},
	}
	return nil
}

// MustRegister calls Register and panics on configuration error.
func MustRegister[T any](reg *ProcessorRegistry, tt TaskType[T], fn ProcessorFunc[T]) {
	if err := Register(reg, tt, fn); err != nil {
		panic(err)
	}
}

// RegisterVoid binds a payload-free task type to fn in reg.
func RegisterVoid(reg *ProcessorRegistry, tt TaskType[Void], fn func(ctx context.Context, tc *TaskContext) error) error {
	if fn == nil {
		return btherr.Configuration("registry, task type, and processor are required")
	}
	return Register(reg, tt, func(ctx context.Context, tc *TaskContext, _ Void) error {
		return fn(ctx, tc)
	})
}

// MustRegisterVoid calls RegisterVoid and panics on configuration error.
func MustRegisterVoid(reg *ProcessorRegistry, tt TaskType[Void], fn func(ctx context.Context, tc *TaskContext) error) {
	if err := RegisterVoid(reg, tt, fn); err != nil {
		panic(err)
	}
}

// Freeze marks the registry immutable so no further processors can be registered.
func (r *ProcessorRegistry) Freeze() {
	r.mu.Lock()
	r.frozen = true
	r.mu.Unlock()
}

// IsEmpty reports whether no processors have been registered.
func (r *ProcessorRegistry) IsEmpty() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.registrations) == 0
}

// TypeNames returns the sorted list of registered task type names.
func (r *ProcessorRegistry) TypeNames() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.registrations))
	for name := range r.registrations {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

func (r *ProcessorRegistry) get(name string) *registration {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.registrations[name]
}
