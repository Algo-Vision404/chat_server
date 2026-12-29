// Command demo runs scripted end-to-end scenarios against an in-process
// server on a scratch database (requires docker compose Postgres).
//
//	go run ./cmd/demo receipts
package main

import (
	"fmt"
	"os"
	"sort"
)

var scenarios = map[string]func() error{
	"receipts": demoReceipts,
	"edits":    demoEdits,
	"typing":   demoTyping,
	"presence": demoPresence,
	"limits":   demoLimits,
	"shutdown": demoShutdown,
}

func main() {
	if len(os.Args) != 2 || scenarios[os.Args[1]] == nil {
		names := make([]string, 0, len(scenarios))
		for n := range scenarios {
			names = append(names, n)
		}
		sort.Strings(names)
		fmt.Fprintf(os.Stderr, "usage: demo <scenario>\nscenarios: %v\n", names)
		os.Exit(2)
	}
	if err := scenarios[os.Args[1]](); err != nil {
		fmt.Println("RESULT: FAIL:", err)
		os.Exit(1)
	}
	fmt.Println("RESULT: PASS")
}
