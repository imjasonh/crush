package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/chainguard-dev/clog"
	_ "github.com/chainguard-dev/clog/gcp/init"
	"github.com/imjasonh/crush/internal/server"
	"github.com/sethvargo/go-envconfig"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

var env = envconfig.MustProcess(context.Background(), &struct {
	Port string `env:"PORT, default=8080"`
}{})

func main() {
	if len(os.Args) > 1 && os.Args[1] == "remaining" {
		if s := os.Getenv("CRUSH_DEADLINE"); s != "" {
			if unix, err := strconv.ParseInt(s, 10, 64); err == nil {
				if rem := time.Until(time.Unix(unix, 0)).Truncate(time.Second); rem > 0 {
					fmt.Printf("%s ", rem)
				}
			}
		}
		return
	}

	ctx := context.Background()
	log := clog.FromContext(ctx)

	lis, err := net.Listen("tcp", ":"+env.Port)
	if err != nil {
		log.Fatalf("listening on :%s: %v", env.Port, err)
	}

	srv := grpc.NewServer()
	server.Register(srv)
	reflection.Register(srv)

	log.Infof("serving on :%s", env.Port)
	if err := srv.Serve(lis); err != nil {
		log.Fatalf("serving: %v", err)
	}
}
