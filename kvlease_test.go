package kvlease

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type stepClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *stepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *stepClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newStepClock() *stepClock {
	return &stepClock{now: time.Date(2026, 8, 17, 12, 0, 0, 0, cst)}
}

func TestAcquireHeldAndExpire(t *testing.T) {
	clk := newStepClock()
	tab, err := NewWithClock(time.Second, clk)
	if err != nil {
		t.Fatal(err)
	}
	if err := tab.Acquire("k", "alice"); err != nil {
		t.Fatal(err)
	}
	if err := tab.Acquire("k", "bob"); !errors.Is(err, ErrHeld) {
		t.Fatalf("want ErrHeld, got %v", err)
	}
	owner, ok := tab.Owner("k")
	if !ok || owner != "alice" {
		t.Fatalf("owner=%q ok=%v", owner, ok)
	}
	clk.advance(time.Second)
	if err := tab.Acquire("k", "bob"); err != nil {
		t.Fatal(err)
	}
	owner, ok = tab.Owner("k")
	if !ok || owner != "bob" {
		t.Fatalf("after expire owner=%q ok=%v", owner, ok)
	}
}

func TestAcquireRefreshOwnLease(t *testing.T) {
	clk := newStepClock()
	tab, err := NewWithClock(time.Second, clk)
	if err != nil {
		t.Fatal(err)
	}
	if err := tab.Acquire("k", "alice"); err != nil {
		t.Fatal(err)
	}
	clk.advance(600 * time.Millisecond)
	if err := tab.Acquire("k", "alice"); err != nil {
		t.Fatal(err)
	}
	clk.advance(600 * time.Millisecond)
	if err := tab.Acquire("k", "bob"); !errors.Is(err, ErrHeld) {
		t.Fatalf("refreshed lease should still hold, got %v", err)
	}
}

func TestEmptyKey(t *testing.T) {
	tab, err := New(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := tab.Acquire("", "alice"); !errors.Is(err, ErrEmpty) {
		t.Fatalf("want ErrEmpty, got %v", err)
	}
	if err := tab.Acquire("k", ""); !errors.Is(err, ErrEmpty) {
		t.Fatalf("want ErrEmpty, got %v", err)
	}
}

func TestInvalidTTL(t *testing.T) {
	_, err := New(0)
	if !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("want ErrInvalidTTL, got %v", err)
	}
	_, err = New(-time.Second)
	if !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("want ErrInvalidTTL, got %v", err)
	}
}

func TestRenewAndRelease(t *testing.T) {
	clk := newStepClock()
	tab, err := NewWithClock(time.Second, clk)
	if err != nil {
		t.Fatal(err)
	}
	if err := tab.Renew("k", "alice"); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("want ErrNotOwner, got %v", err)
	}
	if err := tab.Acquire("k", "alice"); err != nil {
		t.Fatal(err)
	}
	if err := tab.Renew("k", "bob"); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("want ErrNotOwner, got %v", err)
	}
	if err := tab.Renew("k", "alice"); err != nil {
		t.Fatal(err)
	}
	if err := tab.Release("k", "bob"); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("want ErrNotOwner, got %v", err)
	}
	if err := tab.Release("k", "alice"); err != nil {
		t.Fatal(err)
	}
	if _, ok := tab.Owner("k"); ok {
		t.Fatal("released key should have no owner")
	}
	clk.advance(0)
	if err := tab.Acquire("k", "alice"); err != nil {
		t.Fatal(err)
	}
	clk.advance(time.Second)
	if err := tab.Renew("k", "alice"); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("expired renew want ErrNotOwner, got %v", err)
	}
	if err := tab.Release("k", "alice"); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("expired release want ErrNotOwner, got %v", err)
	}
}

func TestKeysCopyAndOrder(t *testing.T) {
	tab, err := New(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := tab.Acquire("b", "o"); err != nil {
		t.Fatal(err)
	}
	if err := tab.Acquire("a", "o"); err != nil {
		t.Fatal(err)
	}
	got := tab.Keys()
	if len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("want [a b], got %v", got)
	}
	got[0] = "z"
	again := tab.Keys()
	if len(again) != 2 || again[0] != "a" || again[1] != "b" {
		t.Fatalf("copy mutated internal, got %v", again)
	}
}

func TestOwnerExpired(t *testing.T) {
	clk := newStepClock()
	tab, err := NewWithClock(time.Millisecond, clk)
	if err != nil {
		t.Fatal(err)
	}
	if err := tab.Acquire("k", "alice"); err != nil {
		t.Fatal(err)
	}
	clk.advance(time.Millisecond)
	if _, ok := tab.Owner("k"); ok {
		t.Fatal("expired owner should be false")
	}
	if keys := tab.Keys(); len(keys) != 0 {
		t.Fatalf("expired keys should be empty, got %v", keys)
	}
}

func TestConcurrentAcquireOneWinner(t *testing.T) {
	tab, err := New(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var wins int32
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			owner := string(rune('a' + n))
			if err := tab.Acquire("k", owner); err == nil {
				atomic.AddInt32(&wins, 1)
			}
		}(i)
	}
	wg.Wait()
	if wins != 1 {
		t.Fatalf("want 1 winner, got %d", wins)
	}
}
