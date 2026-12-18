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
	live       bool
	bytes      []byte
}

// Ledger owns up to Capacity buffers. A single host state owner serializes calls.
type Ledger struct {
	entries [Capacity]entry
}

// Adopt transfers ownership of data to the ledger on success.
func (l *Ledger) Adopt(data []byte) (Handle, bool) {
	for i := range l.entries {
		item := &l.entries[i]
		if item.live || item.generation == math.MaxUint32 {
			continue
		}
		item.generation++
		item.live = true
		item.bytes = data
		return Handle{Slot: uint32(i), Generation: item.generation}, true
	}
	return Handle{}, false
}

// Bytes returns the live payload. The owner may write it until delivering it.
func (l *Ledger) Bytes(handle Handle) ([]byte, bool) {
	item := l.lookup(handle)
	if item == nil {
		return nil, false
	}
	return item.bytes, true
}

// Release clears the owned reference. A stale or repeated release fails.
func (l *Ledger) Release(handle Handle) bool {
	item := l.lookup(handle)
	if item == nil {
		return false
	}
	item.live = false
	item.bytes = nil
	return true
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
