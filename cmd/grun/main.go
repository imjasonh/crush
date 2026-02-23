package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/chainguard-dev/clog"
	"github.com/imjasonh/clod-run/internal/client"
	"github.com/imjasonh/clod-run/internal/repl"
)

func main() {
	ctx := context.Background()
	log := clog.FromContext(ctx)

	service := flag.String("service", os.Getenv("GRUN_SERVICE"), "Cloud Run service host:port (or set GRUN_SERVICE)")
	insecure := flag.Bool("insecure", false, "disable TLS and auth (for local testing)")
	flag.Parse()

	if *service == "" {
		fmt.Fprintln(os.Stderr, "error: --service or GRUN_SERVICE is required")
		flag.Usage()
		os.Exit(1)
	}

	opts := client.Options{
		Service:  *service,
		Insecure: *insecure,
	}

	cli, conn, err := client.Dial(ctx, opts)
	if err != nil {
		log.Fatalf("connecting: %v", err)
	}
	defer conn.Close()

	args := flag.Args()
	if len(args) == 0 {
		// REPL mode.
		if err := repl.Run(ctx, cli); err != nil {
			log.Fatalf("repl: %v", err)
		}
		return
	}

	// One-shot mode.
	exitCode, err := client.Run(ctx, cli, args, os.Stdin, os.Stdout, os.Stderr)
	if err != nil {
		log.Fatalf("exec: %v", err)
	}
	os.Exit(exitCode)
}
