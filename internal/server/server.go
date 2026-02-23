package server

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/chainguard-dev/clog"
	"github.com/creack/pty"
	pb "github.com/imjasonh/crush/gen/crush/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ExecServer struct {
	pb.UnimplementedExecServiceServer

	// grpcServer is used to gracefully stop the server after an Exec
	// call completes, ensuring the Cloud Run instance is replaced.
	grpcServer *grpc.Server

	// used tracks whether Exec has already been called. Only one Exec
	// is allowed per server lifetime.
	used sync.Once
}

func Register(s *grpc.Server) {
	pb.RegisterExecServiceServer(s, &ExecServer{grpcServer: s})
}

func (s *ExecServer) Exec(stream grpc.BidiStreamingServer[pb.ExecRequest, pb.ExecResponse]) error {
	ctx := stream.Context()
	log := clog.FromContext(ctx)

	// Only allow one Exec per server lifetime. Reject any subsequent calls.
	allowed := false
	s.used.Do(func() { allowed = true })
	if !allowed {
		return status.Error(codes.Unavailable, "instance already used")
	}

	// First message must be a StartRequest.
	req, err := stream.Recv()
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "receiving start request: %v", err)
	}
	start := req.GetStart()
	if start == nil {
		return status.Error(codes.InvalidArgument, "first message must be a StartRequest")
	}
	if len(start.Command) == 0 {
		return status.Error(codes.InvalidArgument, "command must not be empty")
	}

	log.Infof("exec: %v", start.Command)

	cmd := exec.CommandContext(ctx, start.Command[0], start.Command[1:]...)
	if start.WorkingDir != "" {
		cmd.Dir = start.WorkingDir
	}
	if len(start.Env) > 0 {
		cmd.Env = os.Environ()
		for k, v := range start.Env {
			cmd.Env = append(cmd.Env, k+"="+v)
		}
	}

	if s := os.Getenv("CLOUD_RUN_TIMEOUT_SECONDS"); s != "" {
		if secs, err := strconv.Atoi(s); err == nil {
			deadline := time.Now().Add(time.Duration(secs) * time.Second)
			if cmd.Env == nil {
				cmd.Env = os.Environ()
			}
			cmd.Env = append(cmd.Env, fmt.Sprintf("CRUSH_DEADLINE=%d", deadline.Unix()))
		}
	}

	if start.Pty != nil {
		return s.execPTY(stream, log, cmd, start.Pty)
	}
	// Setpgid allows sending signals to the process group. Not used in
	// PTY mode because creack/pty sets Setsid, which conflicts.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return s.execPipes(stream, log, cmd)
}

func (s *ExecServer) execPTY(
	stream grpc.BidiStreamingServer[pb.ExecRequest, pb.ExecResponse],
	log *clog.Logger,
	cmd *exec.Cmd,
	wsProto *pb.WindowSize,
) error {
	ptmx, err := pty.StartWithSize(cmd, &pty.Winsize{
		Rows: uint16(wsProto.Rows),
		Cols: uint16(wsProto.Cols),
	})
	if err != nil {
		return status.Errorf(codes.Internal, "starting command with pty: %v", err)
	}
	defer ptmx.Close()

	// Set the PTY to raw input mode so readline has full control over
	// echo and line editing. Output processing is kept enabled.
	if err := configurePTY(ptmx); err != nil {
		log.Warnf("configuring pty: %v", err)
	}

	var sendMu sync.Mutex

	// Stream PTY output to client as stdout (stderr is merged in PTY mode).
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		streamOutput(stream, &sendMu, ptmx, func(data []byte) *pb.ExecResponse {
			return &pb.ExecResponse{Response: &pb.ExecResponse_Stdout{Stdout: data}}
		})
	}()

	// Read stdin/signals/resize from client.
	go func() {
		for {
			req, err := stream.Recv()
			if err != nil {
				return
			}
			switch v := req.Request.(type) {
			case *pb.ExecRequest_Stdin:
				if _, err := ptmx.Write(v.Stdin); err != nil {
					return
				}
			case *pb.ExecRequest_Signal:
				sig := signalFromProto(v.Signal)
				if sig == 0 {
					continue
				}
				if cmd.Process != nil {
					if err := cmd.Process.Signal(sig); err != nil {
						log.Warnf("sending signal %v: %v", sig, err)
					}
				}
			case *pb.ExecRequest_Resize:
				if err := pty.Setsize(ptmx, &pty.Winsize{
					Rows: uint16(v.Resize.Rows),
					Cols: uint16(v.Resize.Cols),
				}); err != nil {
					log.Warnf("resizing pty: %v", err)
				}
			}
		}
	}()

	wg.Wait()
	exitStatus := &pb.ExitStatus{}
	if err := cmd.Wait(); err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitStatus.Code = int32(exitErr.ExitCode())
		} else {
			exitStatus.Error = err.Error()
			exitStatus.Code = -1
		}
	}

	sendMu.Lock()
	defer sendMu.Unlock()
	err = stream.Send(&pb.ExecResponse{
		Response: &pb.ExecResponse_ExitStatus{ExitStatus: exitStatus},
	})

	go s.grpcServer.GracefulStop()

	return err
}

func (s *ExecServer) execPipes(
	stream grpc.BidiStreamingServer[pb.ExecRequest, pb.ExecResponse],
	log *clog.Logger,
	cmd *exec.Cmd,
) error {
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return status.Errorf(codes.Internal, "creating stdout pipe: %v", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return status.Errorf(codes.Internal, "creating stderr pipe: %v", err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return status.Errorf(codes.Internal, "creating stdin pipe: %v", err)
	}

	if err := cmd.Start(); err != nil {
		return status.Errorf(codes.Internal, "starting command: %v", err)
	}

	// sendMu protects concurrent sends on the stream.
	var sendMu sync.Mutex

	// Stream stdout and stderr back to the client.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		streamOutput(stream, &sendMu, stdout, func(data []byte) *pb.ExecResponse {
			return &pb.ExecResponse{Response: &pb.ExecResponse_Stdout{Stdout: data}}
		})
	}()
	go func() {
		defer wg.Done()
		streamOutput(stream, &sendMu, stderr, func(data []byte) *pb.ExecResponse {
			return &pb.ExecResponse{Response: &pb.ExecResponse_Stderr{Stderr: data}}
		})
	}()

	// Read stdin/signals from client in the background.
	go func() {
		defer stdin.Close()
		for {
			req, err := stream.Recv()
			if err != nil {
				return
			}
			switch v := req.Request.(type) {
			case *pb.ExecRequest_Stdin:
				if _, err := stdin.Write(v.Stdin); err != nil {
					return
				}
			case *pb.ExecRequest_Signal:
				sig := signalFromProto(v.Signal)
				if sig == 0 {
					continue
				}
				if cmd.Process != nil {
					if err := cmd.Process.Signal(sig); err != nil {
						log.Warnf("sending signal %v: %v", sig, err)
					}
				}
			}
		}
	}()

	// Wait for stdout/stderr to drain, then wait for the process.
	wg.Wait()
	exitStatus := &pb.ExitStatus{}
	if err := cmd.Wait(); err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitStatus.Code = int32(exitErr.ExitCode())
		} else {
			exitStatus.Error = err.Error()
			exitStatus.Code = -1
		}
	}

	sendMu.Lock()
	defer sendMu.Unlock()
	err = stream.Send(&pb.ExecResponse{
		Response: &pb.ExecResponse_ExitStatus{ExitStatus: exitStatus},
	})

	// Stop the gRPC server after the RPC completes so the Cloud Run
	// instance is replaced with a fresh one for future requests.
	go s.grpcServer.GracefulStop()

	return err
}

func streamOutput(
	stream grpc.BidiStreamingServer[pb.ExecRequest, pb.ExecResponse],
	mu *sync.Mutex,
	r io.Reader,
	wrap func([]byte) *pb.ExecResponse,
) {
	buf := make([]byte, 32*1024)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			data := make([]byte, n)
			copy(data, buf[:n])
			mu.Lock()
			_ = stream.Send(wrap(data))
			mu.Unlock()
		}
		if err != nil {
			return
		}
	}
}

func signalFromProto(sig pb.Signal) syscall.Signal {
	switch sig {
	case pb.Signal_SIGNAL_INT:
		return syscall.SIGINT
	case pb.Signal_SIGNAL_TERM:
		return syscall.SIGTERM
	case pb.Signal_SIGNAL_KILL:
		return syscall.SIGKILL
	default:
		return 0
	}
}
