package server

import (
	"context"
	"io"
	"net"
	"os/exec"
	"strings"
	"testing"

	"github.com/creack/pty"
	pb "github.com/imjasonh/crush/gen/crush/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// requirePTY skips the test if PTY allocation is not available
// (e.g., in sandboxed environments).
func requirePTY(t *testing.T) {
	t.Helper()
	cmd := exec.Command("true")
	f, err := pty.Start(cmd)
	if err != nil {
		t.Skipf("PTY allocation not available: %v", err)
	}
	f.Close()
	cmd.Wait()
}

func setup(t *testing.T) pb.ExecServiceClient {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	t.Cleanup(func() { lis.Close() })

	srv := grpc.NewServer()
	Register(srv, srv.GracefulStop)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dialing bufconn: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	return pb.NewExecServiceClient(conn)
}

func startExec(t *testing.T, client pb.ExecServiceClient, command ...string) grpc.BidiStreamingClient[pb.ExecRequest, pb.ExecResponse] {
	t.Helper()
	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatalf("opening exec stream: %v", err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{Command: command}},
	}); err != nil {
		t.Fatalf("sending start request: %v", err)
	}
	return stream
}

func collectOutput(t *testing.T, stream grpc.BidiStreamingClient[pb.ExecRequest, pb.ExecResponse]) (stdout, stderr string, exitCode int32) {
	t.Helper()
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			t.Fatal("stream ended without ExitStatus")
		}
		if err != nil {
			t.Fatalf("receiving response: %v", err)
		}
		switch v := resp.Response.(type) {
		case *pb.ExecResponse_Stdout:
			stdout += string(v.Stdout)
		case *pb.ExecResponse_Stderr:
			stderr += string(v.Stderr)
		case *pb.ExecResponse_ExitStatus:
			return stdout, stderr, v.ExitStatus.Code
		}
	}
}

func TestEcho(t *testing.T) {
	client := setup(t)
	stream := startExec(t, client, "echo", "hello world")
	stream.CloseSend()

	stdout, _, exitCode := collectOutput(t, stream)
	if exitCode != 0 {
		t.Errorf("exit code = %d, want 0", exitCode)
	}
	if stdout != "hello world\n" {
		t.Errorf("stdout = %q, want %q", stdout, "hello world\n")
	}
}

func TestStderr(t *testing.T) {
	client := setup(t)
	stream := startExec(t, client, "sh", "-c", "echo err >&2")
	stream.CloseSend()

	_, stderr, exitCode := collectOutput(t, stream)
	if exitCode != 0 {
		t.Errorf("exit code = %d, want 0", exitCode)
	}
	if stderr != "err\n" {
		t.Errorf("stderr = %q, want %q", stderr, "err\n")
	}
}

func TestExitCode(t *testing.T) {
	client := setup(t)
	stream := startExec(t, client, "sh", "-c", "exit 42")
	stream.CloseSend()

	_, _, exitCode := collectOutput(t, stream)
	if exitCode != 42 {
		t.Errorf("exit code = %d, want 42", exitCode)
	}
}

func TestStdin(t *testing.T) {
	client := setup(t)
	stream := startExec(t, client, "cat")

	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Stdin{Stdin: []byte("hello from stdin")},
	}); err != nil {
		t.Fatalf("sending stdin: %v", err)
	}
	stream.CloseSend()

	stdout, _, exitCode := collectOutput(t, stream)
	if exitCode != 0 {
		t.Errorf("exit code = %d, want 0", exitCode)
	}
	if stdout != "hello from stdin" {
		t.Errorf("stdout = %q, want %q", stdout, "hello from stdin")
	}
}

func TestNoStartRequest(t *testing.T) {
	client := setup(t)
	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatalf("opening exec stream: %v", err)
	}
	// Send stdin without a start request first.
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Stdin{Stdin: []byte("hello")},
	}); err != nil {
		t.Fatalf("sending stdin: %v", err)
	}
	_, err = stream.Recv()
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestEmptyCommand(t *testing.T) {
	client := setup(t)
	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatalf("opening exec stream: %v", err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{}},
	}); err != nil {
		t.Fatalf("sending start request: %v", err)
	}
	_, err = stream.Recv()
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func TestSignal(t *testing.T) {
	client := setup(t)
	stream := startExec(t, client, "sleep", "60")

	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Signal{Signal: pb.Signal_SIGNAL_KILL},
	}); err != nil {
		t.Fatalf("sending signal: %v", err)
	}
	stream.CloseSend()

	_, _, exitCode := collectOutput(t, stream)
	if exitCode == 0 {
		t.Error("expected non-zero exit code after SIGKILL")
	}
}

func TestSecondExecRejected(t *testing.T) {
	lis := bufconn.Listen(1024 * 1024)
	t.Cleanup(func() { lis.Close() })

	srv := grpc.NewServer()
	Register(srv, srv.GracefulStop)
	go func() { srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dialing bufconn: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	client := pb.NewExecServiceClient(conn)

	// First Exec should succeed.
	stream := startExec(t, client, "echo", "first")
	stream.CloseSend()
	stdout, _, exitCode := collectOutput(t, stream)
	if exitCode != 0 {
		t.Fatalf("first exec: exit code = %d, want 0", exitCode)
	}
	if stdout != "first\n" {
		t.Fatalf("first exec: stdout = %q, want %q", stdout, "first\n")
	}

	// Immediately try a second Exec, before GracefulStop has completed.
	// The sync.Once guard should reject it with Unavailable.
	stream2, err := client.Exec(context.Background())
	if err != nil {
		// Connection-level error is acceptable.
		return
	}
	if err := stream2.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{Command: []string{"echo", "second"}}},
	}); err != nil {
		return
	}
	_, err = stream2.Recv()
	if err == nil {
		t.Fatal("second Exec should have been rejected, but succeeded")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got: %v", err)
	}
	if st.Code() != codes.Unavailable {
		t.Errorf("second Exec error code = %v, want Unavailable", st.Code())
	}
}

func TestServerStopsAfterExec(t *testing.T) {
	lis := bufconn.Listen(1024 * 1024)
	t.Cleanup(func() { lis.Close() })

	srv := grpc.NewServer()
	Register(srv, srv.GracefulStop)
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		srv.Serve(lis)
	}()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dialing bufconn: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	client := pb.NewExecServiceClient(conn)

	stream := startExec(t, client, "echo", "done")
	stream.CloseSend()
	collectOutput(t, stream)

	// GracefulStop should cause Serve to return.
	<-serveDone
}

func startExecPTY(t *testing.T, client pb.ExecServiceClient, rows, cols uint32, command ...string) grpc.BidiStreamingClient[pb.ExecRequest, pb.ExecResponse] {
	t.Helper()
	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatalf("opening exec stream: %v", err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command: command,
			Pty:     &pb.WindowSize{Rows: rows, Cols: cols},
		}},
	}); err != nil {
		t.Fatalf("sending start request: %v", err)
	}
	return stream
}

func TestPTYEcho(t *testing.T) {
	requirePTY(t)
	client := setup(t)
	stream := startExecPTY(t, client, 24, 80, "echo", "hello pty")
	stream.CloseSend()

	stdout, _, exitCode := collectOutput(t, stream)
	if exitCode != 0 {
		t.Errorf("exit code = %d, want 0", exitCode)
	}
	// PTY may add \r\n line endings.
	if got := strings.TrimSpace(stdout); got != "hello pty" {
		t.Errorf("stdout = %q, want %q", got, "hello pty")
	}
}

func TestPTYStdin(t *testing.T) {
	requirePTY(t)
	client := setup(t)
	// Use head -1 which exits after reading one line. Plain cat won't
	// get EOF because ICANON is disabled on the PTY (Ctrl+D is not
	// interpreted by the line discipline).
	stream := startExecPTY(t, client, 24, 80, "head", "-1")

	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Stdin{Stdin: []byte("pty input\n")},
	}); err != nil {
		t.Fatalf("sending stdin: %v", err)
	}
	stream.CloseSend()

	stdout, _, exitCode := collectOutput(t, stream)
	if exitCode != 0 {
		t.Errorf("exit code = %d, want 0", exitCode)
	}
	if !strings.Contains(stdout, "pty input") {
		t.Errorf("stdout = %q, want it to contain %q", stdout, "pty input")
	}
}

func TestEnvAndWorkingDir(t *testing.T) {
	client := setup(t)

	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatalf("opening exec stream: %v", err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command:    []string{"sh", "-c", "echo $TESTVAR && pwd"},
			Env:        map[string]string{"TESTVAR": "hello"},
			WorkingDir: "/tmp",
		}},
	}); err != nil {
		t.Fatalf("sending start request: %v", err)
	}
	stream.CloseSend()

	stdout, _, exitCode := collectOutput(t, stream)
	if exitCode != 0 {
		t.Errorf("exit code = %d, want 0", exitCode)
	}
	want := "hello\n/tmp\n"
	// On macOS /tmp is a symlink to /private/tmp.
	alt := "hello\n/private/tmp\n"
	if stdout != want && stdout != alt {
		t.Errorf("stdout = %q, want %q or %q", stdout, want, alt)
	}
}
