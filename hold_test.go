package dblocker

import (
	"context"
	"errors"
	"testing"
	"time"
)

// mockStore makes a store on the mock driver whose waits for a lock are
// limited to unlock.
func mockStore(t *testing.T, unlock time.Duration) *Store {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s, err := NewWithConnectDBFuncAndTimeouts(ctx, DefaultConnectDBFunc, "mock", "", &unlock, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// A writer that holds its lock for longer than the unlock timeout keeps
// it: a second writer that asks meanwhile does not get the database, and
// gives up when its own wait runs out.
func TestAWriterKeepsItsLockPastTheUnlockTimeout(t *testing.T) {
	s := mockStore(t, 300*time.Millisecond)
	ctx := context.Background()

	release, _, err := s.RWGetDBx("id", ctx, "first")
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(250 * time.Millisecond)

	start := time.Now()
	release2, _, err := s.RWGetDBx("id", ctx, "second")
	if err == nil {
		release2()
		t.Fatalf("The second writer got the lock after %v, while the first writer still held it.", time.Since(start).Round(time.Millisecond))
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("The second writer failed with %v, not a deadline.", err)
	}
	release()

	release3, _, err := s.RWGetDBx("id", ctx, "third")
	if err != nil {
		t.Fatalf("A writer could not get the lock after it was released: %v.", err)
	}
	release3()
}

// The time that a request spends waiting does not shorten its hold on the
// lock once it has it.
func TestTheWaitDoesNotShortenTheHold(t *testing.T) {
	s := mockStore(t, 300*time.Millisecond)
	ctx := context.Background()

	releaseA, _, err := s.RWGetDBx("id", ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(200*time.Millisecond, releaseA)

	// B waits about 200 ms, then holds the lock until 450 ms, which is past
	// 300 ms from when it began to wait.
	releaseB, _, err := s.RWGetDBx("id", ctx, "b")
	if err != nil {
		t.Fatal(err)
	}
	bReleased := make(chan time.Time, 1)
	time.AfterFunc(250*time.Millisecond, func() { bReleased <- time.Now(); releaseB() })

	time.Sleep(150 * time.Millisecond)
	releaseC, _, err := s.ReadGetDBx("id", ctx, "c")
	if err != nil {
		t.Fatal(err)
	}
	got := time.Now()
	releaseC()
	if released := <-bReleased; got.Before(released) {
		t.Fatalf("A reader got the lock %v before the writer released it.", released.Sub(got).Round(time.Millisecond))
	}
}

// A lock whose caller never releases it is released when the hold limit
// runs out, so that a forgotten release cannot stop every later request.
func TestTheHoldLimitReleasesAForgottenLock(t *testing.T) {
	s := mockStore(t, time.Second)
	hold := 200 * time.Millisecond
	s.HoldTimeout = &hold
	ctx := context.Background()

	if _, _, err := s.RWGetDBx("id", ctx, "forgotten"); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	release, _, err := s.RWGetDBx("id", ctx, "next")
	if err != nil {
		t.Fatalf("The next writer did not get the lock after the hold limit: %v.", err)
	}
	release()
	if waited := time.Since(start); waited < 150*time.Millisecond {
		t.Errorf("The next writer got the lock after %v, before the hold limit ran out.", waited)
	}
}

// A lock is released when the context passed to the request ends.
func TestTheRequestsContextReleasesTheLock(t *testing.T) {
	s := mockStore(t, time.Second)
	reqCtx, endRequest := context.WithCancel(context.Background())
	if _, _, err := s.RWGetDBx("id", reqCtx, "request"); err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(100*time.Millisecond, endRequest)
	release, _, err := s.RWGetDBx("id", context.Background(), "next")
	if err != nil {
		t.Fatalf("The lock was not released when its request ended: %v.", err)
	}
	release()
}
