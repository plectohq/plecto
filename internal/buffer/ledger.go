// Package buffer holds application payloads outside core memory.
package buffer

import "math"

const Capacity = 64

// Handle identifies one allocation even when a slot is reused.
type Handle struct {
	Slot       uint32
	Generation uint32
}

type entry struct {
	generation uint32
	owner      bool
	retained   map[uint64]struct{}
	live       bool
	bytes      []byte
}

// Ledger owns up to Capacity buffers. Retained references share one byte slice.
// A single host state owner serializes calls.
type Ledger struct {
	entries    [Capacity]entry
	operations map[uint64]Handle
}

// Adopt transfers ownership of data to the ledger on success.
func (l *Ledger) Adopt(data []byte) (Handle, bool) {
	for i := range l.entries {
		item := &l.entries[i]
		if item.live || item.generation == math.MaxUint32 {
			continue
		}
		item.generation++
		item.owner = true
		item.retained = nil
		item.live = true
		item.bytes = data
		return Handle{Slot: uint32(i), Generation: item.generation}, true
	}
	return Handle{}, false
}

// Bytes returns the live payload. Callers must keep it immutable while references are retained.
func (l *Ledger) Bytes(handle Handle) ([]byte, bool) {
	item := l.lookup(handle)
	if item == nil {
		return nil, false
	}
	return item.bytes, true
}

// Retain keeps one recipient reference identified by its nonzero send operation.
func (l *Ledger) Retain(handle Handle, operation uint64) bool {
	item := l.lookup(handle)
	if item == nil || operation == 0 {
		return false
	}
	if _, exists := l.operations[operation]; exists {
		return false
	}
	if item.retained == nil {
		item.retained = make(map[uint64]struct{})
	}
	if l.operations == nil {
		l.operations = make(map[uint64]Handle)
	}
	item.retained[operation] = struct{}{}
	l.operations[operation] = handle
	return true
}

// Release drops the caller-owned reference once.
func (l *Ledger) Release(handle Handle) bool {
	item := l.lookup(handle)
	if item == nil || !item.owner {
		return false
	}
	item.owner = false
	l.collect(item)
	return true
}

// ReleaseRetained drops one named recipient reference once.
func (l *Ledger) ReleaseRetained(handle Handle, operation uint64) bool {
	item := l.lookup(handle)
	if item == nil {
		return false
	}
	owned, exists := l.operations[operation]
	if !exists || owned != handle {
		return false
	}
	if _, exists := item.retained[operation]; !exists {
		return false
	}
	delete(item.retained, operation)
	delete(l.operations, operation)
	l.collect(item)
	return true
}

func (l *Ledger) collect(item *entry) {
	if item.owner || len(item.retained) != 0 {
		return
	}
	item.live = false
	item.bytes = nil
	item.retained = nil
}

func (l *Ledger) lookup(handle Handle) *entry {
	if handle.Slot >= Capacity {
		return nil
	}
	item := &l.entries[handle.Slot]
	if !item.live || item.generation != handle.Generation {
		return nil
	}
	return item
}
