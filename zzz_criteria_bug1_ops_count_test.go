package kvlease_test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Bz-Lxt/kvlease"
)

func TestOpsMatchesSuccessfulAcquires(t *testing.T) {
	tab, err := kvlease.New(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	const n = 200
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			if err := tab.Acquire(fmt.Sprintf("k-%d", i), "owner"); err != nil {
				errs <- err
			}
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("Acquire: %v", err)
	}
	if got := len(tab.Keys()); got != n {
		t.Fatalf("Keys=%d want %d", got, n)
	}
	if tab.Ops() != n {
		t.Fatalf("Ops=%d want %d", tab.Ops(), n)
	}
}
