package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/chainguard-dev/clog"
	_ "github.com/chainguard-dev/clog/gcp/init"
	"github.com/imjasonh/crush/internal/server"
	"github.com/sethvargo/go-envconfig"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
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

	grpcSrv := grpc.NewServer()
	reflection.Register(grpcSrv)

	httpSrv := &http.Server{}
	es := server.Register(grpcSrv, func() {
		httpSrv.Shutdown(context.Background())
	})

	mux := http.NewServeMux()
	mux.Handle("/ws", es.WebSocketHandler())
	mux.Handle("/", server.StaticHandler())

	// Route gRPC (detected by content-type) to grpcServer, else to mux.
	httpSrv.Handler = h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 && strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
			grpcSrv.ServeHTTP(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	}), &http2.Server{})

	lis, err := net.Listen("tcp", ":"+env.Port)
	if err != nil {
		log.Fatalf("listening on :%s: %v", env.Port, err)
	}

	log.Infof("serving on :%s", env.Port)
	if err := httpSrv.Serve(lis); err != nil && err != http.ErrServerClosed {
		log.Fatalf("serving: %v", err)
	}
}
