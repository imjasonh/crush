package client

import (
	"context"
	"fmt"
	"io"
	pb "github.com/imjasonh/clod-run/gen/clodrun/v1"
	"github.com/imjasonh/clod-run/internal/auth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

type Options struct {
	Service  string
	Insecure bool
}

// Dial connects to the gRPC server and returns a client.
func Dial(ctx context.Context, opts Options) (pb.ExecServiceClient, *grpc.ClientConn, error) {
	var dialOpts []grpc.DialOption

	if opts.Insecure {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewClientTLSFromCert(nil, "")))
		creds, err := auth.TokenCredentials(ctx, "https://"+opts.Service)
		if err != nil {
			return nil, nil, fmt.Errorf("creating credentials: %w", err)
		}
		dialOpts = append(dialOpts, creds)
	}

	conn, err := grpc.NewClient(opts.Service, dialOpts...)
	if err != nil {
		return nil, nil, fmt.Errorf("dialing %s: %w", opts.Service, err)
	}
	return pb.NewExecServiceClient(conn), conn, nil
}

// Run executes a command on the remote server and streams I/O.
func Run(ctx context.Context, client pb.ExecServiceClient, command []string, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
	stream, err := client.Exec(ctx)
	if err != nil {
		return -1, fmt.Errorf("opening exec stream: %w", err)
	}

	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{Command: command}},
	}); err != nil {
		return -1, fmt.Errorf("sending start request: %w", err)
	}

	// Forward stdin in the background.
	go func() {
		defer stream.CloseSend()
		if stdin == nil {
			return
		}
		buf := make([]byte, 32*1024)
		for {
			n, err := stdin.Read(buf)
			if n > 0 {
				data := make([]byte, n)
				copy(data, buf[:n])
				if sendErr := stream.Send(&pb.ExecRequest{
					Request: &pb.ExecRequest_Stdin{Stdin: data},
				}); sendErr != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()

	// Receive responses.
	exitCode := -1

	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return -1, fmt.Errorf("receiving response: %w", err)
		}
		switch v := resp.Response.(type) {
		case *pb.ExecResponse_Stdout:
			stdout.Write(v.Stdout)
		case *pb.ExecResponse_Stderr:
			stderr.Write(v.Stderr)
		case *pb.ExecResponse_ExitStatus:
			exitCode = int(v.ExitStatus.Code)
		}
	}

	return exitCode, nil
}
