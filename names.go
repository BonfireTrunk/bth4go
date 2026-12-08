package bth

import (
	"context"
	"fmt"
	"sync"

	"github.com/BonfireTrunk/bth4go/spi"
)

const unknownName = "unknown"

// names caches bidirectional mappings between queue/type names and store IDs.
// IDs are permanent, so hits are served without I/O and reverse misses reload the registry once.
type names struct {
	store      spi.TaskStore
	mu         sync.RWMutex
	queueIDs   map[string]int
	typeIDs    map[string]int
	queueNames map[int]string
	typeNames  map[int]string
}

func newNames(store spi.TaskStore) *names {
	return &names{
		store:      store,
		queueIDs:   make(map[string]int),
		typeIDs:    make(map[string]int),
		queueNames: make(map[int]string),
		typeNames:  make(map[int]string),
	}
}

func (n *names) queueID(ctx context.Context, name string) (int, error) {
	n.mu.RLock()
	id, ok := n.queueIDs[name]
	n.mu.RUnlock()
	if ok {
		return id, nil
	}
	id, err := n.store.QueueID(ctx, name)
	if err != nil {
		return 0, err
	}
	n.mu.Lock()
	n.queueIDs[name] = id
	n.queueNames[id] = name
	n.mu.Unlock()
	return id, nil
}

// knownQueueID looks up an already-registered queue without registering a new one.
func (n *names) knownQueueID(ctx context.Context, name string) (int, bool, error) {
	n.mu.RLock()
	id, ok := n.queueIDs[name]
	n.mu.RUnlock()
	if ok {
		return id, true, nil
	}
	all, err := n.store.QueueNames(ctx)
	if err != nil {
		return 0, false, err
	}
	n.mu.Lock()
	for i, qn := range all {
		n.queueNames[i] = qn
		n.queueIDs[qn] = i
	}
	id, ok = n.queueIDs[name]
	n.mu.Unlock()
	return id, ok, nil
}

func (n *names) typeID(ctx context.Context, name string) (int, error) {
	n.mu.RLock()
	id, ok := n.typeIDs[name]
	n.mu.RUnlock()
	if ok {
		return id, nil
	}
	id, err := n.store.TypeID(ctx, name)
	if err != nil {
		return 0, err
	}
	n.mu.Lock()
	n.typeIDs[name] = id
	n.typeNames[id] = name
	n.mu.Unlock()
	return id, nil
}

func (n *names) queueName(ctx context.Context, id int) (string, error) {
	name, ok, err := n.knownQueueName(ctx, id)
	if err != nil {
		return "", err
	}
	if !ok {
		return fmt.Sprintf("#%d", id), nil
	}
	return name, nil
}

func (n *names) typeName(ctx context.Context, id int) (string, error) {
	name, ok, err := n.knownTypeName(ctx, id)
	if err != nil {
		return "", err
	}
	if !ok {
		return fmt.Sprintf("#%d", id), nil
	}
	return name, nil
}

func (n *names) queueNameOrUnknown(ctx context.Context, id int) string {
	name, ok, err := n.knownQueueName(ctx, id)
	if err != nil || !ok {
		return unknownName
	}
	return name
}

func (n *names) typeNameOrUnknown(ctx context.Context, id int) string {
	name, ok, err := n.knownTypeName(ctx, id)
	if err != nil || !ok {
		return unknownName
	}
	return name
}

func (n *names) knownQueueName(ctx context.Context, id int) (string, bool, error) {
	n.mu.RLock()
	name, ok := n.queueNames[id]
	n.mu.RUnlock()
	if ok {
		return name, true, nil
	}
	if id <= 0 {
		return "", false, nil
	}
	all, err := n.store.QueueNames(ctx)
	if err != nil {
		return "", false, err
	}
	n.mu.Lock()
	for i, qn := range all {
		n.queueNames[i] = qn
		n.queueIDs[qn] = i
	}
	name, ok = n.queueNames[id]
	n.mu.Unlock()
	return name, ok, nil
}

func (n *names) knownTypeName(ctx context.Context, id int) (string, bool, error) {
	n.mu.RLock()
	name, ok := n.typeNames[id]
	n.mu.RUnlock()
	if ok {
		return name, true, nil
	}
	if id <= 0 {
		return "", false, nil
	}
	all, err := n.store.TypeNames(ctx)
	if err != nil {
		return "", false, err
	}
	n.mu.Lock()
	for i, tn := range all {
		n.typeNames[i] = tn
		n.typeIDs[tn] = i
	}
	name, ok = n.typeNames[id]
	n.mu.Unlock()
	return name, ok, nil
}

func (n *names) view(ctx context.Context, rec spi.TaskRecord) (TaskView, error) {
	qn, err := n.queueName(ctx, rec.QueueID)
	if err != nil {
		return TaskView{}, err
	}
	tn, err := n.typeName(ctx, rec.TypeID)
	if err != nil {
		return TaskView{}, err
	}
	return NewTaskView(rec, qn, tn), nil
}
