package videojet

import (
	"context"
	"strings"
	"testing"
	"time"
)

func sessionDriver(replies string) (*Driver, *deliveryConn) {
	c := &deliveryConn{response: strings.NewReader(replies)}
	return &Driver{conn: c, Timeout: time.Second, generation: 2, session: 3, sessionConnection: 2, sessionValid: true, serialization: true, lastSent: 3}, c
}
func TestVideojetResumeChecksQueueAndPreservesIt(t *testing.T) {
	d, c := sessionDriver("GST|2|0|label|100|\rSLR|1|\rSRC|2|\rSLR|1|\rGST|2|0|label|101|\rSLR|2|\rSRC|1|\rSLR|2|\r")
	first, err := d.PauseCheckpoint(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	now, err := d.VerifyResume(context.Background(), first)
	if err != nil {
		t.Fatal(err)
	}
	if now.Session != first.Session || now.LastPrintedIndex != 2 || now.Template != "label" {
		t.Fatalf("checkpoint=%+v", now)
	}
	for _, cmd := range c.writes {
		if cmd != "GST\r" && cmd != "SLR\r" && cmd != "SRC\r" {
			t.Fatalf("destructive command: %s", cmd)
		}
	}
}
func TestVideojetResumeRejectsUnknownQueueAndCounters(t *testing.T) {
	for _, reply := range []string{
		"GST|2|0|label|100|\rSLR|1|\rSRC|0|\rSLR|1|\r", // lost queue
		"GST|2|0|label|100|\rSLR|0|\rSRC|2|\rSLR|0|\r", // reset index
		"GST|2|0|label|100|\rSLR|4|\rSRC|0|\rSLR|4|\r", // foreign index
		"GST|1|42|label|100|\r",                        // hardware fault
		"GST|2|0|label|100|\rERR\r",                    // malformed response
	} {
		t.Run(reply, func(t *testing.T) {
			d, _ := sessionDriver(reply)
			d.lastObserved = 1
			if _, err := d.PauseCheckpoint(context.Background()); err == nil {
				t.Fatal("accepted unknown queue")
			}
			if d.sessionValid {
				t.Fatal("uncertainty was not latched")
			}
		})
	}
}
func TestVideojetResumeNeverReconnects(t *testing.T) {
	d, c := sessionDriver("")
	d.conn = nil
	if _, err := d.PauseCheckpoint(context.Background()); err == nil {
		t.Fatal("missing connection accepted")
	}
	if len(c.writes) != 0 {
		t.Fatal("performed IO on lost session")
	}
	d, c = sessionDriver("")
	d.generation++
	if _, err := d.PauseCheckpoint(context.Background()); err == nil || len(c.writes) != 0 {
		t.Fatal("changed connection accepted")
	}
}
func TestVideojetResumeDetectsDisconnectDuringProbe(t *testing.T) {
	d, _ := sessionDriver("GST|2|0|label|100|\r")
	if _, err := d.PauseCheckpoint(context.Background()); err == nil {
		t.Fatal("lost reply accepted")
	}
	if d.conn != nil || d.sessionValid {
		t.Fatal("connection loss not invalidated")
	}
}

func TestVideojetSerializationDoesNotAutoReconnect(t *testing.T) {
	d, _ := sessionDriver("")
	d.conn = nil
	if _, err := d.sendRaw("GST"); err == nil {
		t.Fatal("lost serialization was reconnected")
	}
	if d.conn != nil {
		t.Fatal("lost connection replaced")
	}
}

func TestVideojetCheckpointUsesActualSessionAndAcceptedIndices(t *testing.T) {
	c := &deliveryConn{response: strings.NewReader("ACK\rACK\rACK\rACK\rACK\rACK\rGST|2|0|label|100|\rSLR|1|\rSRC|2|\rSLR|1|\r")}
	d := &Driver{conn: c, Timeout: time.Second, generation: 1}
	if err := d.InitSession("DATAMATRIX", 1000, nil); err != nil {
		t.Fatal(err)
	}
	if loaded, err := d.PrintBatchIndexed("DATAMATRIX", 1, []string{"one", "two", "three"}); err != nil || loaded != 3 {
		t.Fatalf("loaded=%d err=%v", loaded, err)
	}
	cp, err := d.PauseCheckpoint(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if cp.LastPrintedIndex != 1 || cp.Session == "" {
		t.Fatalf("checkpoint=%+v", cp)
	}
	if len(c.writes) != 10 {
		t.Fatalf("unexpected commands: %v", c.writes)
	}
}
