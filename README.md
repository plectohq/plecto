# Plecto

Plecto is a brokerless peer messaging library. Its Go API sends and receives multipart messages over a caller-provided
`net.Conn`. The caller owns connection setup and peer authorization.

```go
package main

import (
	"context"
	"net"

	"github.com/plectohq/plecto"
)

func exchange(ctx context.Context, netConn net.Conn) error {
	conn, err := plecto.NewConn(ctx, netConn, plecto.Config{Channel: "control"})
	if err != nil {
		return err
	}
	defer conn.Close()

	if err := conn.Send(ctx, []byte("hello")); err != nil {
		return err
	}
	delivery, err := conn.Receive(ctx)
	if err != nil {
		return err
	}
	defer delivery.Release()
	return nil
}
```

See [`examples/controller`](examples/controller) for a runnable controller and worker example, and
[`docs/wire-0.1.md`](docs/wire-0.1.md) for the experimental wire protocol.

Run the tests with:

```sh
go test ./...
```
