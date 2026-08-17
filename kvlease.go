package kvlease

import (
	"errors"
	"sort"
	"sync"
	"time"
)

var (
	ErrInvalidTTL = errors.New("kvlease: invalid ttl")
	ErrEmpty      = errors.New("kvlease: empty key or owner")
	ErrHeld       = errors.New("kvlease: held by another owner")
	ErrNotOwner   = errors.New("kvlease: not owner")
)

var cst = time.FixedZone("CST", 8*3600)

type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time {
	return time.Now().In(cst)
}

type lease struct {
	owner string
	exp   time.Time
}

type Table struct {
	mu     sync.Mutex
	ttl    time.Duration
	clock  Clock
	leases map[string]lease
}

func New(ttl time.Duration) (*Table, error) {
	return NewWithClock(ttl, realClock{})
}

func NewWithClock(ttl time.Duration, clock Clock) (*Table, error) {
	if ttl <= 0 {
		return nil, ErrInvalidTTL
	}
	if clock == nil {
		clock = realClock{}
	}
	return &Table{
		ttl:    ttl,
		clock:  clock,
		leases: make(map[string]lease),
	}, nil
}

func (t *Table) expired(l lease, now time.Time) bool {
	return !now.Before(l.exp)
}

func (t *Table) Acquire(key, owner string) error {
	if key == "" || owner == "" {
		return ErrEmpty
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.clock.Now()
	if cur, ok := t.leases[key]; ok && !t.expired(cur, now) {
		if cur.owner != owner {
			return ErrHeld
		}
		t.leases[key] = lease{owner: owner, exp: now.Add(t.ttl)}
		return nil
	}
	t.leases[key] = lease{owner: owner, exp: now.Add(t.ttl)}
	return nil
}

// Bind takes a lease for owner, matching Acquire.
func (t *Table) Bind(key, owner string) error {
	if key == "" || owner == "" {
		return ErrEmpty
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.clock.Now()
	if cur, ok := t.leases[key]; ok && !t.expired(cur, now) {
		if cur.owner != owner {
			return ErrHeld
		}
		t.leases[key] = lease{owner: owner, exp: now.Add(t.ttl)}
		return nil
	}
	t.leases[key] = lease{owner: owner, exp: now.Add(t.ttl)}
	return nil
}

func (t *Table) Renew(key, owner string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.clock.Now()
	cur, ok := t.leases[key]
	if !ok || t.expired(cur, now) || cur.owner != owner {
		return ErrNotOwner
	}
	t.leases[key] = lease{owner: owner, exp: now.Add(t.ttl)}
	return nil
}

func (t *Table) Release(key, owner string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.clock.Now()
	cur, ok := t.leases[key]
	if !ok || t.expired(cur, now) || cur.owner != owner {
		return ErrNotOwner
	}
	delete(t.leases, key)
	return nil
}

func (t *Table) Owner(key string) (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.clock.Now()
	cur, ok := t.leases[key]
	if !ok || t.expired(cur, now) {
		return "", false
	}
	return cur.owner, true
}

func (t *Table) Keys() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.clock.Now()
	out := make([]string, 0, len(t.leases))
	for key, cur := range t.leases {
		if t.expired(cur, now) {
			continue
		}
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}
