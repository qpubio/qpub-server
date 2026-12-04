// Command qpub-bench is a black-box load harness for the qpub server. It only
// speaks the public control, REST, and WebSocket protocols.
package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	switch os.Args[1] {
	case "ws":
		machine = startMachineSampler()
		runWS(os.Args[2:])
	case "queue":
		machine = startMachineSampler()
		runQueue(os.Args[2:])
	case "summarize":
		runSummarize(os.Args[2:])
	case "gate":
		runGate(os.Args[2:])
	default:
		usage()
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: qpub-bench ws|queue|summarize|gate [flags]")
	os.Exit(2)
}
