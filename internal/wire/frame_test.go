package wire_test

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/plectohq/plecto/internal/wire"
)

func TestHelloSmoke(t *testing.T) {
	raw, err := wire.HelloFrame().AppendTo(nil)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := wire.ReadFrame(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if frame.Type != wire.Hello || frame.Flags != 0 || frame.Channel != 0 ||
		hex.EncodeToString(frame.Body) != "0000000100000000" {
		t.Fatalf("decoded HELLO type=%d flags=%d channel=%d body=%x", frame.Type, frame.Flags, frame.Channel, frame.Body)
	}
	const golden = "504d010000000000000000080000000100000000"
	if got := hex.EncodeToString(raw); got != golden {
		t.Fatalf("encoded HELLO %s, want %s", got, golden)
	}
}
