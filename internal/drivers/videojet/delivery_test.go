package videojet

import (
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

type deliveryConn struct {
	response *strings.Reader
	writes   []string
	short    bool
}

func (c *deliveryConn) Write(p []byte) (int, error) {
	c.writes = append(c.writes, string(p))
	if c.short {
		return len(p) / 2, nil
	}
	return len(p), nil
}
func (c *deliveryConn) Read(p []byte) (int, error)     { return c.response.Read(p) }
func (*deliveryConn) Close() error                     { return nil }
func (*deliveryConn) LocalAddr() net.Addr              { return nil }
func (*deliveryConn) RemoteAddr() net.Addr             { return nil }
func (*deliveryConn) SetDeadline(time.Time) error      { return nil }
func (*deliveryConn) SetReadDeadline(time.Time) error  { return nil }
func (*deliveryConn) SetWriteDeadline(time.Time) error { return nil }

func TestPartialBatchReportsFailureWithoutSendingRemainingCodes(t *testing.T) {
	for _, reply := range []string{"ACK\rERR\r", "ACK\r"} {
		t.Run(reply, func(t *testing.T) {
			conn := &deliveryConn{response: strings.NewReader(reply)}
			d := &Driver{conn: conn, Timeout: time.Second}
			loaded, err := d.PrintBatchIndexed("DATAMATRIX", 41, []string{"one", "two", "three"})
			if loaded != 1 || err == nil {
				t.Fatalf("loaded=%d err=%v", loaded, err)
			}
			if len(conn.writes) != 2 {
				t.Fatalf("unexpected sends: %v", conn.writes)
			}
			if !strings.Contains(err.Error(), "42") {
				t.Fatalf("missing failed index: %v", err)
			}
			if reply == "ACK\r" && !errors.Is(err, io.EOF) {
				t.Fatalf("lost transport error: %v", err)
			}
		})
	}
}

func TestShortWriteReportsUnknownDelivery(t *testing.T) {
	conn := &deliveryConn{short: true, response: strings.NewReader("ACK\r")}
	d := &Driver{conn: conn, Timeout: time.Second}
	loaded, err := d.PrintBatchIndexed("DATAMATRIX", 1, []string{"code"})
	if loaded != 0 || !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("loaded=%d err=%v", loaded, err)
	}
	if len(conn.writes) != 1 || d.conn != nil {
		t.Fatal("short write was replayed or connection retained")
	}
}
