package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/chainguard-dev/clog"
	pb "github.com/imjasonh/crush/gen/crush/v1"
	"github.com/imjasonh/crush/internal/client"
	"github.com/imjasonh/crush/internal/config"
	"github.com/imjasonh/crush/internal/repl"
)

// envFlags collects repeated -e KEY=VALUE flags.
type envFlags []string

func (e *envFlags) String() string { return strings.Join(*e, ", ") }
func (e *envFlags) Set(v string) error {
	if !strings.Contains(v, "=") {
		return fmt.Errorf("expected KEY=VALUE, got %q", v)
	}
	*e = append(*e, v)
	return nil
}

// volumeFlags collects repeated -v local:remote flags.
type volumeFlags []string

func (f *volumeFlags) String() string { return strings.Join(*f, ", ") }
func (f *volumeFlags) Set(v string) error {
	if !strings.Contains(v, ":") {
		return fmt.Errorf("expected LOCAL:REMOTE, got %q", v)
	}
	*f = append(*f, v)
	return nil
}

func main() {
	ctx := context.Background()
	log := clog.FromContext(ctx)

	var envs envFlags
	var vols volumeFlags
	service := flag.String("service", os.Getenv("CRUSH_SERVICE"), "Cloud Run service host:port (or set CRUSH_SERVICE)")
	insecure := flag.Bool("insecure", false, "disable TLS and auth (for local testing)")
	wsFlag := flag.String("workspace", "", "named workspace for persistent storage")
	flag.Var(&envs, "e", "environment variable in KEY=VALUE form (repeatable)")
	flag.Var(&vols, "v", "volume mount in LOCAL:REMOTE form (repeatable)")
	flag.Parse()

	var mounts []client.Mount
	for _, v := range vols {
		local, remote, _ := strings.Cut(v, ":")
		mounts = append(mounts, client.Mount{LocalPath: local, RemotePath: remote})
	}

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("loading config: %v", err)
	}

	// Build env: config set < config passthrough < -e flags.
	env := make(map[string]string)
	for k, v := range cfg.Env.Set {
		env[k] = v
	}
	for _, k := range cfg.Env.Passthrough {
		if v, ok := os.LookupEnv(k); ok {
			env[k] = v
		}
	}
	for _, e := range envs {
		k, v, _ := strings.Cut(e, "=")
		env[k] = v
	}
	var network *pb.NetworkPolicy
	if cfg.Network.Allow != nil {
		network = &pb.NetworkPolicy{Allow: cfg.Network.Allow}
	}

	// Workspace: flag overrides config.
	ws := cfg.Workspace.Name
	if *wsFlag != "" {
		ws = *wsFlag
	}
	persist := cfg.Workspace.Persist

	if *service == "" {
		fmt.Fprintln(os.Stderr, "error: --service or CRUSH_SERVICE is required")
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
		if err := repl.Run(ctx, cli, env, mounts, network, ws, persist); err != nil {
			log.Fatalf("repl: %v", err)
		}
		return
	}

	// One-shot mode.
	exitCode, err := client.Run(ctx, cli, args, env, mounts, network, ws, persist, os.Stdin, os.Stdout, os.Stderr)
	if err != nil {
		log.Fatalf("exec: %v", err)
	}
	os.Exit(exitCode)
}
