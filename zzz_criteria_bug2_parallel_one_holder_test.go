package kvlease_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Bz-Lxt/kvlease"
)

func TestParallelLeaseOnlyOneHolder(t *testing.T) {
	tab, err := kvlease.New(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	const n = 200
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	wg.Add(n)
	for i := 0; i < n; i++ {
		i := i
		go func() {
			defer wg.Done()
			<-start
			err := tab.Bind("k", fmt.Sprintf("o%d", i))
			if err == nil {
				mu.Lock()
				wins++
				mu.Unlock()
				return
			}
			if !errors.Is(err, kvlease.ErrHeld) {
				t.Error(err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if wins != 1 {
		t.Fatalf("holders=%d want 1", wins)
	}
}
