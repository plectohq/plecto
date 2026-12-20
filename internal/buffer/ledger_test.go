package buffer

import (
	"bytes"
	"testing"
)

func TestLedgerSharedReferencesReleaseIndependently(t *testing.T) {
	var ledger Ledger
	want := []byte("shared payload")
	handle, ok := ledger.Adopt(append([]byte(nil), want...))
	if !ok {
		t.Fatal("ledger did not adopt the initial reference")
	}
	if !ledger.Retain(handle, 101) || !ledger.Retain(handle, 102) {
		t.Fatal("ledger did not retain both recipient references")
	}
	if ledger.Retain(handle, 101) || ledger.Retain(handle, 0) || ledger.ReleaseRetained(handle, 999) {
		t.Fatal("ledger accepted a duplicate or invalid recipient token")
	}
	other, ok := ledger.Adopt([]byte("other payload"))
	if !ok || ledger.Retain(other, 101) || !ledger.Release(other) {
		t.Fatal("ledger did not enforce token uniqueness across live buffers")
	}
	if !ledger.Release(handle) {
		t.Fatal("ledger did not release the caller reference")
	}
	if ledger.Release(handle) {
		t.Fatal("ledger accepted a duplicate caller-reference release")
	}
	if got, ok := ledger.Bytes(handle); !ok || !bytes.Equal(got, want) {
		t.Fatal("shared payload disappeared after the caller reference was released")
	}
	if !ledger.ReleaseRetained(handle, 101) || ledger.ReleaseRetained(handle, 101) {
		t.Fatal("ledger did not release the first recipient reference")
	}
	if got, ok := ledger.Bytes(handle); !ok || !bytes.Equal(got, want) {
		t.Fatal("shared payload disappeared before the final recipient release")
	}
	if !ledger.ReleaseRetained(handle, 102) {
		t.Fatal("ledger did not release the final recipient reference")
	}
	if _, ok := ledger.Bytes(handle); ok || ledger.Release(handle) || ledger.ReleaseRetained(handle, 102) {
		t.Fatal("ledger kept the buffer live after the final reference release")
	}
	newHandle, ok := ledger.Adopt([]byte("replacement"))
	if !ok || newHandle.Slot != handle.Slot || newHandle.Generation == handle.Generation {
		t.Fatal("ledger did not reuse the released slot at a new generation")
	}
	if ledger.ReleaseRetained(handle, 102) || !ledger.Retain(newHandle, 102) {
		t.Fatal("stale recipient token affected the reused buffer generation")
	}
	if !ledger.Release(newHandle) || !ledger.ReleaseRetained(newHandle, 102) {
		t.Fatal("replacement recipient reference did not settle")
	}
}
