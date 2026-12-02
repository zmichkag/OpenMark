package markem

import (
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

type deliveryConn struct {
	writes   int
	writeErr error
	short    bool
}

func (c *deliveryConn) Write(p []byte) (int, error) {
	c.writes++
	if c.writeErr != nil || c.short {
		return len(p) / 2, c.writeErr
	}
	return len(p), nil
}
func (*deliveryConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (*deliveryConn) Close() error                     { return nil }
func (*deliveryConn) LocalAddr() net.Addr              { return nil }
func (*deliveryConn) RemoteAddr() net.Addr             { return nil }
func (*deliveryConn) SetDeadline(time.Time) error      { return nil }
func (*deliveryConn) SetReadDeadline(time.Time) error  { return nil }
func (*deliveryConn) SetWriteDeadline(time.Time) error { return nil }

func TestQueueDeliveryDoesNotReconnectAndReplay(t *testing.T) {
	for _, scenario := range []string{"partial-write", "short-write", "lost-ack"} {
		t.Run(scenario, func(t *testing.T) {
			// A second connection is possible, but must never receive this batch.
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			conn := &deliveryConn{short: scenario == "short-write"}
			writeErr := errors.New("connection failed after partial write")
			if scenario == "partial-write" {
				conn.writeErr = writeErr
			}
			d := New("127.0.0.1", listener.Addr().(*net.TCPAddr).Port, "Actor1")
			d.conn = conn
			loaded, err := d.PrintBatchIndexed("DATAMATRIX", 1, []string{"code"})
			if err == nil || loaded != 0 {
				t.Fatalf("loaded=%d err=%v", loaded, err)
			}
			if scenario == "partial-write" && !errors.Is(err, writeErr) {
				t.Fatalf("original write error lost: %v", err)
			}
			if scenario == "lost-ack" && !strings.Contains(err.Error(), "unknown") {
				t.Fatalf("missing uncertainty: %v", err)
			}
			if conn.writes != 1 {
				t.Fatalf("writes=%d", conn.writes)
			}
			if d.totalSent != 0 {
				t.Fatalf("unconfirmed batch counted as accepted: %d", d.totalSent)
			}
			_ = listener.(*net.TCPListener).SetDeadline(time.Now().Add(20 * time.Millisecond))
			unexpected, acceptErr := listener.Accept()
			if acceptErr == nil {
				unexpected.Close()
				t.Fatal("reconnected after ambiguous delivery")
			}
			if e, ok := acceptErr.(net.Error); !ok || !e.Timeout() {
				t.Fatalf("accept: %v", acceptErr)
			}
		})
	}
}
