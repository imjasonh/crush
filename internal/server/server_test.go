package server

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/creack/pty"
	pb "github.com/imjasonh/crush/gen/crush/v1"
	"github.com/imjasonh/crush/internal/volume"
	"github.com/imjasonh/crush/internal/workspace"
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
	Register(srv, nil)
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

type execResult struct {
	stdout, stderr string
	exitCode       int32
	downloads      map[string]*bytes.Buffer // mount_id -> tar data
	deleted        map[string][]string      // mount_id -> deleted relative paths
}

func collectOutput(t *testing.T, stream grpc.BidiStreamingClient[pb.ExecRequest, pb.ExecResponse]) (stdout, stderr string, exitCode int32) {
	t.Helper()
	r := collectAll(t, stream)
	return r.stdout, r.stderr, r.exitCode
}

func collectAll(t *testing.T, stream grpc.BidiStreamingClient[pb.ExecRequest, pb.ExecResponse]) execResult {
	t.Helper()
	r := execResult{
		downloads: make(map[string]*bytes.Buffer),
		deleted:   make(map[string][]string),
	}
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
			r.stdout += string(v.Stdout)
		case *pb.ExecResponse_Stderr:
			r.stderr += string(v.Stderr)
		case *pb.ExecResponse_Download:
			buf, ok := r.downloads[v.Download.MountId]
			if !ok {
				buf = &bytes.Buffer{}
				r.downloads[v.Download.MountId] = buf
			}
			buf.Write(v.Download.Data)
			r.deleted[v.Download.MountId] = append(r.deleted[v.Download.MountId], v.Download.Deleted...)
		case *pb.ExecResponse_ExitStatus:
			r.exitCode = v.ExitStatus.Code
			return r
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
	Register(srv, nil)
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
	Register(srv, nil)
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

func TestVolumeUploadAndDownload(t *testing.T) {
	client := setup(t)

	// Create a local dir with a file to upload.
	localDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(localDir, "hello.txt"), []byte("original content"), 0o644); err != nil {
		t.Fatal(err)
	}

	remoteDir := filepath.Join(t.TempDir(), "mounted")

	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatalf("opening exec stream: %v", err)
	}

	// Send StartRequest with a volume mount.
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command: []string{"sh", "-c", "echo modified > " + filepath.Join(remoteDir, "hello.txt")},
			Volumes: []*pb.VolumeMount{{RemotePath: remoteDir}},
		}},
	}); err != nil {
		t.Fatalf("sending start request: %v", err)
	}

	// Upload the local dir as a tar stream.
	r, err := volume.Pack(localDir)
	if err != nil {
		t.Fatalf("packing local dir: %v", err)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{
			MountId: "0",
			Data:    data,
		}},
	}); err != nil {
		t.Fatalf("sending upload data: %v", err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{
			MountId: "0",
			Eof:     true,
		}},
	}); err != nil {
		t.Fatalf("sending upload EOF: %v", err)
	}
	stream.CloseSend()

	// Collect output including downloads.
	result := collectAll(t, stream)
	if result.exitCode != 0 {
		t.Errorf("exit code = %d, want 0 (stderr: %s)", result.exitCode, result.stderr)
	}

	// The server should have sent back a download with the modified file.
	dlBuf, ok := result.downloads["0"]
	if !ok {
		t.Fatal("no download received for mount 0")
	}

	// Extract the download to a temp dir and check contents.
	extractDir := t.TempDir()
	if err := volume.Unpack(dlBuf, extractDir); err != nil {
		t.Fatalf("unpacking download: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(extractDir, "hello.txt"))
	if err != nil {
		t.Fatalf("reading downloaded file: %v", err)
	}
	if string(got) != "modified\n" {
		t.Errorf("downloaded content = %q, want %q", string(got), "modified\n")
	}
}

func TestVolumeMultipleMounts(t *testing.T) {
	client := setup(t)

	// Create two local dirs with files.
	localDir0 := t.TempDir()
	if err := os.WriteFile(filepath.Join(localDir0, "a.txt"), []byte("aaa"), 0o644); err != nil {
		t.Fatal(err)
	}
	localDir1 := t.TempDir()
	if err := os.WriteFile(filepath.Join(localDir1, "b.txt"), []byte("bbb"), 0o644); err != nil {
		t.Fatal(err)
	}

	remoteDir0 := filepath.Join(t.TempDir(), "m0")
	remoteDir1 := filepath.Join(t.TempDir(), "m1")

	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatalf("opening exec stream: %v", err)
	}

	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command: []string{"sh", "-c",
				"echo AAA > " + filepath.Join(remoteDir0, "a.txt") + " && " +
					"echo BBB > " + filepath.Join(remoteDir1, "b.txt")},
			Volumes: []*pb.VolumeMount{
				{RemotePath: remoteDir0},
				{RemotePath: remoteDir1},
			},
		}},
	}); err != nil {
		t.Fatalf("sending start request: %v", err)
	}

	// Upload both mounts.
	for i, dir := range []string{localDir0, localDir1} {
		id := strconv.Itoa(i)
		r, err := volume.Pack(dir)
		if err != nil {
			t.Fatalf("packing dir %d: %v", i, err)
		}
		data, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&pb.ExecRequest{
			Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{MountId: id, Data: data}},
		}); err != nil {
			t.Fatal(err)
		}
		if err := stream.Send(&pb.ExecRequest{
			Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{MountId: id, Eof: true}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	stream.CloseSend()

	result := collectAll(t, stream)
	if result.exitCode != 0 {
		t.Errorf("exit code = %d, want 0 (stderr: %s)", result.exitCode, result.stderr)
	}

	// Check both downloads.
	for i, want := range []struct {
		file, content string
	}{
		{"a.txt", "AAA\n"},
		{"b.txt", "BBB\n"},
	} {
		id := strconv.Itoa(i)
		dlBuf, ok := result.downloads[id]
		if !ok {
			t.Errorf("no download for mount %s", id)
			continue
		}
		extractDir := t.TempDir()
		if err := volume.Unpack(dlBuf, extractDir); err != nil {
			t.Fatalf("unpacking mount %s: %v", id, err)
		}
		got, err := os.ReadFile(filepath.Join(extractDir, want.file))
		if err != nil {
			t.Fatalf("reading %s from mount %s: %v", want.file, id, err)
		}
		if string(got) != want.content {
			t.Errorf("mount %s %s = %q, want %q", id, want.file, string(got), want.content)
		}
	}
}

func TestVolumeNoChanges(t *testing.T) {
	client := setup(t)

	// Upload a file but don't modify it — should get no download.
	localDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(localDir, "unchanged.txt"), []byte("same"), 0o644); err != nil {
		t.Fatal(err)
	}

	remoteDir := filepath.Join(t.TempDir(), "mounted")

	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatalf("opening exec stream: %v", err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command: []string{"echo", "noop"},
			Volumes: []*pb.VolumeMount{{RemotePath: remoteDir}},
		}},
	}); err != nil {
		t.Fatal(err)
	}

	r, err := volume.Pack(localDir)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{MountId: "0", Data: data}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{MountId: "0", Eof: true}},
	}); err != nil {
		t.Fatal(err)
	}
	stream.CloseSend()

	result := collectAll(t, stream)
	if result.exitCode != 0 {
		t.Errorf("exit code = %d, want 0", result.exitCode)
	}
	if len(result.downloads) != 0 {
		t.Errorf("expected no downloads when files unchanged, got %d", len(result.downloads))
	}
}

func TestVolumeDeleteFile(t *testing.T) {
	client := setup(t)

	// Upload two files, delete one remotely, verify deletion is reported.
	localDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(localDir, "keep.txt"), []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "remove.txt"), []byte("bye"), 0o644); err != nil {
		t.Fatal(err)
	}

	remoteDir := filepath.Join(t.TempDir(), "mounted")

	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatalf("opening exec stream: %v", err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command: []string{"rm", filepath.Join(remoteDir, "remove.txt")},
			Volumes: []*pb.VolumeMount{{RemotePath: remoteDir}},
		}},
	}); err != nil {
		t.Fatal(err)
	}

	r, err := volume.Pack(localDir)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{MountId: "0", Data: data}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{MountId: "0", Eof: true}},
	}); err != nil {
		t.Fatal(err)
	}
	stream.CloseSend()

	result := collectAll(t, stream)
	if result.exitCode != 0 {
		t.Errorf("exit code = %d, want 0 (stderr: %s)", result.exitCode, result.stderr)
	}

	// The download should report remove.txt as deleted.
	deleted := result.deleted["0"]
	found := false
	for _, d := range deleted {
		if d == "remove.txt" {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("deleted = %v, want it to contain %q", deleted, "remove.txt")
	}

	// There should be no tar data for the unchanged file (no modifications).
	if buf, ok := result.downloads["0"]; ok && buf.Len() > 0 {
		t.Errorf("expected no tar data (only deletions), got %d bytes", buf.Len())
	}
}

func TestVolumeMidSessionUpload(t *testing.T) {
	client := setup(t)

	remoteDir := filepath.Join(t.TempDir(), "mounted")
	localDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(localDir, "file.txt"), []byte("v1"), 0o644); err != nil {
		t.Fatal(err)
	}

	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	// Command polls until file.txt content changes from "v1", then prints it.
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command: []string{"sh", "-c",
				"for i in $(seq 50); do " +
					"if [ \"$(cat " + filepath.Join(remoteDir, "file.txt") + ")\" != 'v1' ]; then " +
					"cat " + filepath.Join(remoteDir, "file.txt") + "; exit 0; " +
					"fi; sleep 0.1; " +
					"done; echo timeout; exit 1"},
			Volumes: []*pb.VolumeMount{{RemotePath: remoteDir}},
		}},
	}); err != nil {
		t.Fatal(err)
	}

	// Send initial upload.
	r, err := volume.Pack(localDir)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{MountId: "0", Data: data}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{MountId: "0", Eof: true}},
	}); err != nil {
		t.Fatal(err)
	}

	// After a delay, send a mid-session upload with updated content.
	go func() {
		time.Sleep(volume.SyncInterval)
		updateDir := t.TempDir()
		os.WriteFile(filepath.Join(updateDir, "file.txt"), []byte("v2"), 0o644)
		r, _ := volume.Pack(updateDir)
		data, _ := io.ReadAll(r)
		stream.Send(&pb.ExecRequest{
			Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{
				MountId: "0",
				Data:    data,
				Eof:     true,
			}},
		})
	}()

	result := collectAll(t, stream)
	if result.exitCode != 0 {
		t.Errorf("exit code = %d, want 0 (stderr: %s)", result.exitCode, result.stderr)
	}
	if !strings.Contains(result.stdout, "v2") {
		t.Errorf("stdout = %q, want it to contain %q", result.stdout, "v2")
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

// fakeWorkspaceStore is a filesystem-backed WorkspaceStore for testing.
// It stores workspace data as tar.gz bytes in memory, keyed by name.
// Lock is a simple mutex per workspace name.
type fakeWorkspaceStore struct {
	mu   sync.Mutex
	data map[string][]byte // name -> tar.gz bytes
	locks map[string]bool
}

func newFakeWorkspaceStore() *fakeWorkspaceStore {
	return &fakeWorkspaceStore{
		data:  make(map[string][]byte),
		locks: make(map[string]bool),
	}
}

func (f *fakeWorkspaceStore) Lock(_ context.Context, name string) (func(context.Context) error, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.locks[name] {
		return nil, fmt.Errorf("workspace %q is locked", name)
	}
	f.locks[name] = true
	return func(_ context.Context) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		delete(f.locks, name)
		return nil
	}, nil
}

func (f *fakeWorkspaceStore) Load(_ context.Context, name string, paths []string) error {
	f.mu.Lock()
	data, ok := f.data[name]
	f.mu.Unlock()
	if !ok {
		return nil // fresh workspace
	}
	gr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return err
	}
	defer gr.Close()
	return workspace.UnpackWhiteout(gr, "/")
}

func (f *fakeWorkspaceStore) Save(_ context.Context, name string, paths []string) error {
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	for _, root := range paths {
		info, err := os.Stat(root)
		if err != nil {
			continue
		}
		if !info.IsDir() {
			if err := fakeAddFile(tw, root); err != nil {
				return err
			}
			continue
		}
		filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			fi, err := d.Info()
			if err != nil {
				return err
			}
			header, err := tar.FileInfoHeader(fi, "")
			if err != nil {
				return err
			}
			header.Name = p
			if d.IsDir() {
				header.Name += "/"
			}
			if err := tw.WriteHeader(header); err != nil {
				return err
			}
			if d.IsDir() {
				return nil
			}
			file, err := os.Open(p)
			if err != nil {
				return err
			}
			defer file.Close()
			_, err = io.Copy(tw, file)
			return err
		})
	}
	tw.Close()
	gw.Close()
	f.mu.Lock()
	f.data[name] = buf.Bytes()
	f.mu.Unlock()
	return nil
}

func fakeAddFile(tw *tar.Writer, path string) error {
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	header, err := tar.FileInfoHeader(fi, "")
	if err != nil {
		return err
	}
	header.Name = path
	if err := tw.WriteHeader(header); err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(tw, f)
	return err
}

func setupWithStore(t *testing.T, store WorkspaceStore) pb.ExecServiceClient {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	t.Cleanup(func() { lis.Close() })

	srv := grpc.NewServer()
	Register(srv, store)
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

func TestWorkspaceSaveAndLoad(t *testing.T) {
	store := newFakeWorkspaceStore()
	persistDir := filepath.Join(t.TempDir(), "persist")
	os.MkdirAll(persistDir, 0o755)

	// Session 1: create a file in the persist path.
	client := setupWithStore(t, store)
	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command:   []string{"sh", "-c", "echo hello > " + filepath.Join(persistDir, "test.txt")},
			Workspace: "test-ws",
			Persist:   []string{persistDir},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	stream.CloseSend()

	result := collectAll(t, stream)
	if result.exitCode != 0 {
		t.Fatalf("session 1: exit code = %d, stderr: %s", result.exitCode, result.stderr)
	}

	// Verify the store has data.
	store.mu.Lock()
	if _, ok := store.data["test-ws"]; !ok {
		t.Fatal("workspace data not saved")
	}
	store.mu.Unlock()

	// Delete the file on disk to simulate a fresh instance.
	os.RemoveAll(persistDir)

	// Session 2: read the file — it should have been restored from the workspace.
	client2 := setupWithStore(t, store)
	stream2, err := client2.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream2.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command:   []string{"cat", filepath.Join(persistDir, "test.txt")},
			Workspace: "test-ws",
			Persist:   []string{persistDir},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	stream2.CloseSend()

	result2 := collectAll(t, stream2)
	if result2.exitCode != 0 {
		t.Fatalf("session 2: exit code = %d, stderr: %s", result2.exitCode, result2.stderr)
	}
	if got := strings.TrimSpace(result2.stdout); got != "hello" {
		t.Errorf("session 2: stdout = %q, want %q", got, "hello")
	}
}

func TestWorkspaceNoChangesSkipsSave(t *testing.T) {
	store := newFakeWorkspaceStore()
	persistDir := filepath.Join(t.TempDir(), "persist")
	os.MkdirAll(persistDir, 0o755)

	// Session 1: create a file.
	client := setupWithStore(t, store)
	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command:   []string{"sh", "-c", "echo data > " + filepath.Join(persistDir, "file.txt")},
			Workspace: "skip-ws",
			Persist:   []string{persistDir},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	stream.CloseSend()
	collectAll(t, stream)

	// Session 2: don't change anything — Save should still succeed.
	client2 := setupWithStore(t, store)
	stream2, err := client2.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream2.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command:   []string{"cat", filepath.Join(persistDir, "file.txt")},
			Workspace: "skip-ws",
			Persist:   []string{persistDir},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	stream2.CloseSend()

	result := collectAll(t, stream2)
	if result.exitCode != 0 {
		t.Fatalf("exit code = %d, stderr: %s", result.exitCode, result.stderr)
	}
	if got := strings.TrimSpace(result.stdout); got != "data" {
		t.Errorf("stdout = %q, want %q", got, "data")
	}
}

func TestWorkspaceInvalidName(t *testing.T) {
	store := newFakeWorkspaceStore()

	client := setupWithStore(t, store)
	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command:   []string{"echo", "hi"},
			Workspace: "../escape",
			Persist:   []string{"/tmp"},
		}},
	}); err != nil {
		t.Fatal(err)
	}

	_, err = stream.Recv()
	if err == nil {
		t.Fatal("expected error for invalid workspace name")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got: %v", err)
	}
	if st.Code() != codes.InvalidArgument {
		t.Errorf("error code = %v, want InvalidArgument", st.Code())
	}
}

func TestWorkspaceMissingPersist(t *testing.T) {
	store := newFakeWorkspaceStore()

	client := setupWithStore(t, store)
	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command:   []string{"echo", "hi"},
			Workspace: "valid-name",
		}},
	}); err != nil {
		t.Fatal(err)
	}

	_, err = stream.Recv()
	if err == nil {
		t.Fatal("expected error for missing persist paths")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got: %v", err)
	}
	if st.Code() != codes.InvalidArgument {
		t.Errorf("error code = %v, want InvalidArgument", st.Code())
	}
}

func TestWorkspaceWithVolumes(t *testing.T) {
	store := newFakeWorkspaceStore()
	persistDir := filepath.Join(t.TempDir(), "persist")
	os.MkdirAll(persistDir, 0o755)

	// Volume mount dir.
	localDir := t.TempDir()
	os.WriteFile(filepath.Join(localDir, "vol.txt"), []byte("from volume"), 0o644)
	remoteDir := filepath.Join(t.TempDir(), "mounted")

	client := setupWithStore(t, store)
	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	// Start with both workspace and volume.
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command: []string{"sh", "-c",
				"cat " + filepath.Join(remoteDir, "vol.txt") + " > " + filepath.Join(persistDir, "saved.txt")},
			Workspace: "vol-ws",
			Persist:   []string{persistDir},
			Volumes:   []*pb.VolumeMount{{RemotePath: remoteDir}},
		}},
	}); err != nil {
		t.Fatal(err)
	}

	// Upload volume data.
	r, err := volume.Pack(localDir)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{MountId: "0", Data: data}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{MountId: "0", Eof: true}},
	}); err != nil {
		t.Fatal(err)
	}
	stream.CloseSend()

	result := collectAll(t, stream)
	if result.exitCode != 0 {
		t.Fatalf("exit code = %d, stderr: %s", result.exitCode, result.stderr)
	}

	// Clean up and verify persistence in a new session.
	os.RemoveAll(persistDir)

	client2 := setupWithStore(t, store)
	stream2, err := client2.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream2.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command:   []string{"cat", filepath.Join(persistDir, "saved.txt")},
			Workspace: "vol-ws",
			Persist:   []string{persistDir},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	stream2.CloseSend()

	result2 := collectAll(t, stream2)
	if result2.exitCode != 0 {
		t.Fatalf("session 2: exit code = %d, stderr: %s", result2.exitCode, result2.stderr)
	}
	if got := strings.TrimSpace(result2.stdout); got != "from volume" {
		t.Errorf("stdout = %q, want %q", got, "from volume")
	}
}

func TestWorkspaceProgressMessages(t *testing.T) {
	store := newFakeWorkspaceStore()
	persistDir := filepath.Join(t.TempDir(), "persist")
	os.MkdirAll(persistDir, 0o755)

	client := setupWithStore(t, store)
	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command:   []string{"echo", "ok"},
			Workspace: "progress-ws",
			Persist:   []string{persistDir},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	stream.CloseSend()

	result := collectAll(t, stream)
	if result.exitCode != 0 {
		t.Fatalf("exit code = %d", result.exitCode)
	}
	if !strings.Contains(result.stderr, "Loading workspace progress-ws") {
		t.Errorf("stderr missing load message, got: %q", result.stderr)
	}
	if !strings.Contains(result.stderr, "Saving workspace progress-ws") {
		t.Errorf("stderr missing save message, got: %q", result.stderr)
	}
}

func TestWorkspaceNoStoreIgnored(t *testing.T) {
	// When no store is configured, workspace fields are silently ignored.
	client := setup(t) // setup passes nil store
	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command:   []string{"echo", "still works"},
			Workspace: "ignored",
			Persist:   []string{"/tmp"},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	stream.CloseSend()

	stdout, _, exitCode := collectOutput(t, stream)
	if exitCode != 0 {
		t.Errorf("exit code = %d, want 0", exitCode)
	}
	if got := strings.TrimSpace(stdout); got != "still works" {
		t.Errorf("stdout = %q, want %q", got, "still works")
	}
}

func TestWorkspaceDeletePersists(t *testing.T) {
	store := newFakeWorkspaceStore()
	persistDir := filepath.Join(t.TempDir(), "persist")
	os.MkdirAll(persistDir, 0o755)

	// Session 1: create two files.
	client := setupWithStore(t, store)
	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command: []string{"sh", "-c",
				"echo keep > " + filepath.Join(persistDir, "keep.txt") +
					" && echo remove > " + filepath.Join(persistDir, "remove.txt")},
			Workspace: "del-ws",
			Persist:   []string{persistDir},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	stream.CloseSend()
	result := collectAll(t, stream)
	if result.exitCode != 0 {
		t.Fatalf("session 1: exit code = %d, stderr: %s", result.exitCode, result.stderr)
	}

	// Wipe disk to simulate fresh instance.
	os.RemoveAll(persistDir)

	// Session 2: delete remove.txt.
	client2 := setupWithStore(t, store)
	stream2, err := client2.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream2.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command:   []string{"rm", filepath.Join(persistDir, "remove.txt")},
			Workspace: "del-ws",
			Persist:   []string{persistDir},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	stream2.CloseSend()
	result2 := collectAll(t, stream2)
	if result2.exitCode != 0 {
		t.Fatalf("session 2: exit code = %d, stderr: %s", result2.exitCode, result2.stderr)
	}

	// Wipe disk again.
	os.RemoveAll(persistDir)

	// Session 3: verify keep.txt exists and remove.txt is gone.
	client3 := setupWithStore(t, store)
	stream3, err := client3.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream3.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command: []string{"sh", "-c",
				"cat " + filepath.Join(persistDir, "keep.txt") +
					" && test ! -f " + filepath.Join(persistDir, "remove.txt") +
					" && echo gone"},
			Workspace: "del-ws",
			Persist:   []string{persistDir},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	stream3.CloseSend()

	result3 := collectAll(t, stream3)
	if result3.exitCode != 0 {
		t.Fatalf("session 3: exit code = %d, stderr: %s", result3.exitCode, result3.stderr)
	}
	if !strings.Contains(result3.stdout, "keep") {
		t.Errorf("stdout should contain 'keep', got: %q", result3.stdout)
	}
	if !strings.Contains(result3.stdout, "gone") {
		t.Errorf("stdout should contain 'gone', got: %q", result3.stdout)
	}
}

func TestWorkspaceLockConflict(t *testing.T) {
	store := newFakeWorkspaceStore()
	persistDir := filepath.Join(t.TempDir(), "persist")
	os.MkdirAll(persistDir, 0o755)

	// Pre-lock the workspace.
	store.mu.Lock()
	store.locks["locked-ws"] = true
	store.mu.Unlock()

	client := setupWithStore(t, store)
	stream, err := client.Exec(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command:   []string{"echo", "hi"},
			Workspace: "locked-ws",
			Persist:   []string{persistDir},
		}},
	}); err != nil {
		t.Fatal(err)
	}

	_, err = stream.Recv()
	if err == nil {
		t.Fatal("expected error for locked workspace")
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got: %v", err)
	}
	if st.Code() != codes.FailedPrecondition {
		t.Errorf("error code = %v, want FailedPrecondition", st.Code())
	}
}
