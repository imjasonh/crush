package main

import (
	"context"
	"net"

	"github.com/chainguard-dev/clog"
	"github.com/imjasonh/clod-run/internal/server"
	"github.com/sethvargo/go-envconfig"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

type config struct {
	Port string `env:"PORT, default=8080"`
}

func main() {
	ctx := context.Background()
	log := clog.FromContext(ctx)

	var cfg config
	envconfig.MustProcess(ctx, &cfg)

	lis, err := net.Listen("tcp", ":"+cfg.Port)
	if err != nil {
		log.Fatalf("listening on :%s: %v", cfg.Port, err)
	}

	srv := grpc.NewServer()
	server.Register(srv)
	reflection.Register(srv)

	log.Infof("serving on :%s", cfg.Port)
	if err := srv.Serve(lis); err != nil {
		log.Fatalf("serving: %v", err)
	}
}
