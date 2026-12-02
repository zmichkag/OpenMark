package bizerba

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestFeedGuardPreservesPendingAndReceivesConfirmations(t *testing.T) {
	fake := newFakeConnection()
	d := newDriver("GLPMax", func() (bcsConnection, error) { return fake, nil })
	defer d.Close()
	var mu sync.RWMutex
	allowed := true
	d.SetSendGuard(func() (func(), bool) {
		mu.RLock()
		if !allowed {
			mu.RUnlock()
			return nil, false
		}
		return mu.RUnlock, true
	})
	if err := d.InitSession("DATAMATRIX", 10, nil); err != nil {
		t.Fatal(err)
	}
	codes := []string{"0104620031245728215?NFCZ<GS>93SwuV", "0104620031245728215ABCDE<GS>931234"}
	if n, err := d.PrintBatchIndexed("DATAMATRIX", 41, codes); err != nil || n != 2 {
		t.Fatalf("enqueue=%d %v", n, err)
	}
	waitForSend(t, fake, fakeSend{"A!GT03", "5?NFCZ"})
	mu.Lock()
	allowed = false
	mu.Unlock()
	fake.spontaneous <- "A!PV01|PW02|unique-41|PD00|KG;-3;200"
	deadline := time.Now().Add(time.Second)
	for {
		last, _ := d.GetLastPrintedIndex()
		if last == 41 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("confirmation not processed while blocked")
		}
		time.Sleep(time.Millisecond)
	}
	free, err := d.GetBufferFreeSpace()
	if err != nil || free != 9 {
		t.Fatalf("pending lost: free=%d err=%v", free, err)
	}
	_, sends, closed := fake.snapshot()
	if closed != 0 {
		t.Fatal("session closed on pause")
	}
	for _, send := range sends {
		if send == (fakeSend{"A!GT03", "5ABCDE"}) || send == (fakeSend{"A!GWC3", "0"}) {
			t.Fatalf("unexpected send while paused: %+v", send)
		}
	}
	mu.Lock()
	allowed = true
	mu.Unlock()
	waitForSend(t, fake, fakeSend{"A!GT03", "5ABCDE"})
	waitForSend(t, fake, fakeSend{"A!GT04", "@1D931234"})
	_, sends, _ = fake.snapshot()
	first, second := 0, 0
	for _, send := range sends {
		if send == (fakeSend{"A!GT03", "5?NFCZ"}) {
			first++
		}
		if send == (fakeSend{"A!GT03", "5ABCDE"}) {
			second++
		}
	}
	if first != 1 || second != 1 {
		t.Fatalf("replayed marks: first=%d second=%d", first, second)
	}
}

func TestFeedGuardReportsPartialTransferBeforeRelease(t *testing.T) {
	fake := newFakeConnection()
	failure := errors.New("crypto field write failed")
	fake.sendErrors["A!GT04"] = failure
	d := newDriver("GLPMax", func() (bcsConnection, error) { return fake, nil })
	defer d.Close()
	var mu sync.Mutex
	held, reported := false, false
	d.SetSendGuard(func() (func(), bool) {
		mu.Lock()
		held = true
		mu.Unlock()
		return func() { mu.Lock(); held = false; mu.Unlock() }, true
	})
	d.SetSendFailureHandler(func(err error) {
		mu.Lock()
		defer mu.Unlock()
		if !held {
			t.Error("failure reported after permit release")
		}
		reported = errors.Is(err, failure)
	})
	if err := d.InitSession("DATAMATRIX", 10, nil); err != nil {
		t.Fatal(err)
	}
	_, err := d.PrintBatchIndexed("DATAMATRIX", 1, []string{"0104620031245728215?NFCZ<GS>93SwuV"})
	if err == nil {
		t.Fatal("partial transfer reported as success")
	}
	mu.Lock()
	defer mu.Unlock()
	if !reported || held {
		t.Fatalf("reported=%v held=%v", reported, held)
	}
}
