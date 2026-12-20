package app

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"time"

	p "qingbook/internal/platform"
)

// Only send a document to an explicitly configured local clamd socket.
// A missing scanner, an incomplete reply, or an error never means clean.
func pdfScanner(socket string) func(context.Context, []byte) error {
	if socket == "" {
		return nil
	}
	return func(ctx context.Context, b []byte) error {
		ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		conn, err := new(net.Dialer).DialContext(ctx, "unix", socket)
		if err != nil {
			return p.Unavailable
		}
		closeConn := func() { _ = conn.Close() }
		stop := context.AfterFunc(ctx, closeConn)
		defer func() {
			if stop() {
				closeConn()
			}
		}()
		deadline, _ := ctx.Deadline()
		if err = conn.SetDeadline(deadline); err != nil {
			return p.Unavailable
		}
		out := bufio.NewWriter(conn)
		if _, err = out.WriteString("zINSTREAM\x00"); err != nil {
			return p.Unavailable
		}
		for len(b) > 0 {
			n := min(len(b), 64<<10)
			if binary.Write(out, binary.BigEndian, uint32(n)) != nil {
				return p.Unavailable
			}
			if _, err = out.Write(b[:n]); err != nil {
				return p.Unavailable
			}
			b = b[n:]
		}
		if binary.Write(out, binary.BigEndian, uint32(0)) != nil || out.Flush() != nil {
			return p.Unavailable
		}
		verdict, err := bufio.NewReader(io.LimitReader(conn, 1024)).ReadString(0)
		if err != nil {
			return p.Unavailable
		}
		if verdict == "stream: OK\x00" {
			return nil
		}
		if strings.HasSuffix(verdict, " FOUND\x00") {
			return p.Invalid
		}
		return p.Unavailable
	}
}
