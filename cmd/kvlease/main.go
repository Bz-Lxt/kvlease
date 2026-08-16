package main

import (
	"fmt"
	"os"
	"time"

	"github.com/Bz-Lxt/kvlease"
)

func main() {
	tab, err := kvlease.New(time.Minute)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	key := "resource"
	owner := "alice"
	if len(os.Args) > 1 {
		key = os.Args[1]
	}
	if len(os.Args) > 2 {
		owner = os.Args[2]
	}
	if err := tab.Acquire(key, owner); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	got, ok := tab.Owner(key)
	fmt.Println(got, ok)
}
