package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/chainguard-dev/clog"
	"github.com/creack/pty"
	pb "github.com/imjasonh/crush/gen/crush/v1"
	"github.com/imjasonh/crush/internal/firewall"
	"github.com/imjasonh/crush/internal/volume"
	"github.com/imjasonh/crush/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// WorkspaceStore is the interface for workspace persistence.
// *workspace.Store is the production implementation backed by GCS.
type WorkspaceStore interface {
	Lock(ctx context.Context, name string) (func(context.Context) error, error)
	Load(ctx context.Context, name string, paths []string) error
	Save(ctx context.Context, name string, paths []string) error
}

type ExecServer struct {
	pb.UnimplementedExecServiceServer

	// grpcServer is used to gracefully stop the server after an Exec
	// call completes, ensuring the Cloud Run instance is replaced.
	grpcServer *grpc.Server

	// store is the workspace store. Nil if persistence is disabled.
	store WorkspaceStore

	// used tracks whether Exec has already been called. Only one Exec
	// is allowed per server lifetime.
	used sync.Once
}

func Register(s *grpc.Server, store WorkspaceStore) {
	pb.RegisterExecServiceServer(s, &ExecServer{grpcServer: s, store: store})
}

// mountInfo tracks a volume mount on the server side.
type mountInfo struct {
	remotePath string
	snapshot   map[string]time.Time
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

	// Acquire workspace lock and load persisted data if configured.
	var wsName string
	var wsPersist []string
	if start.Workspace != "" && s.store != nil {
		if err := workspace.ValidateName(start.Workspace); err != nil {
			return status.Errorf(codes.InvalidArgument, "invalid workspace name: %v", err)
		}
		if len(start.Persist) == 0 {
			return status.Error(codes.InvalidArgument, "workspace requires at least one persist path")
		}
		wsName = start.Workspace
		wsPersist = start.Persist
		unlock, err := s.store.Lock(ctx, wsName)
		if err != nil {
			return status.Errorf(codes.FailedPrecondition, "locking workspace: %v", err)
		}
		// Use a context that survives stream cancellation so the
		// unlock GCS DELETE still succeeds after GracefulStop.
		unlockCtx := context.WithoutCancel(ctx)
		defer func() {
			if err := unlock(unlockCtx); err != nil {
				log.Warnf("releasing workspace lock: %v", err)
			}
		}()
		stream.Send(&pb.ExecResponse{
			Response: &pb.ExecResponse_Stderr{Stderr: []byte("Loading workspace " + wsName + "...\r\n")},
		})
		if err := s.store.Load(ctx, wsName, wsPersist); err != nil {
			return status.Errorf(codes.Internal, "loading workspace: %v", err)
		}
	}

	// Receive volume uploads if any volumes were requested.
	var mounts []mountInfo
	if len(start.Volumes) > 0 {
		mounts, err = receiveUploads(stream, log, start.Volumes)
		if err != nil {
			return err
		}
	}

	if start.Network != nil {
		if err := firewall.Apply(ctx, start.Network); err != nil {
			log.Warnf("applying network policy: %v", err)
		}
	}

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
		return s.execPTY(stream, log, cmd, start.Pty, mounts, wsName, wsPersist)
	}
	// Setpgid allows sending signals to the process group. Not used in
	// PTY mode because creack/pty sets Setsid, which conflicts.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return s.execPipes(stream, log, cmd, mounts, wsName, wsPersist)
}

// receiveUploads reads FileChunk upload messages from the stream until all
// mounts have received their EOF marker. It extracts each tar to the
// corresponding remote path and takes an mtime snapshot for later sync.
func receiveUploads(
	stream grpc.BidiStreamingServer[pb.ExecRequest, pb.ExecResponse],
	log *clog.Logger,
	volumes []*pb.VolumeMount,
) ([]mountInfo, error) {
	// Accumulate tar data per mount_id.
	bufs := make(map[string]*bytes.Buffer)
	done := make(map[string]bool)
	for i := range volumes {
		bufs[strconv.Itoa(i)] = &bytes.Buffer{}
	}

	for len(done) < len(volumes) {
		req, err := stream.Recv()
		if err != nil {
			return nil, status.Errorf(codes.Internal, "receiving upload: %v", err)
		}
		upload := req.GetUpload()
		if upload == nil {
			return nil, status.Error(codes.InvalidArgument, "expected upload chunk during volume transfer")
		}
		buf, ok := bufs[upload.MountId]
		if !ok {
			return nil, status.Errorf(codes.InvalidArgument, "unknown mount_id %q", upload.MountId)
		}
		if len(upload.Data) > 0 {
			buf.Write(upload.Data)
		}
		if upload.Eof {
			done[upload.MountId] = true
		}
	}

	// Extract each tar and snapshot mtimes.
	mounts := make([]mountInfo, len(volumes))
	for i, vol := range volumes {
		id := strconv.Itoa(i)
		dest := vol.RemotePath
		if err := os.MkdirAll(dest, 0o755); err != nil {
			return nil, status.Errorf(codes.Internal, "creating mount dir %s: %v", dest, err)
		}
		if err := volume.Unpack(bufs[id], dest); err != nil {
			return nil, status.Errorf(codes.Internal, "extracting upload to %s: %v", dest, err)
		}
		log.Infof("volume %d: extracted to %s", i, dest)
		snap, err := volume.Snapshot(dest)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "snapshotting %s: %v", dest, err)
		}
		mounts[i] = mountInfo{remotePath: dest, snapshot: snap}
	}
	return mounts, nil
}

// syncMounts checks for changed or deleted files in each mount and sends
// download chunks to the client. It updates snapshots in place.
func syncMounts(
	stream grpc.BidiStreamingServer[pb.ExecRequest, pb.ExecResponse],
	sendMu *sync.Mutex,
	mountsMu *sync.Mutex,
	mounts []mountInfo,
) {
	for i := range mounts {
		m := &mounts[i]

		mountsMu.Lock()
		changed, err := volume.Changed(m.remotePath, m.snapshot)
		if err != nil {
			mountsMu.Unlock()
			continue
		}
		deleted := volume.Deleted(m.remotePath, m.snapshot)
		mountsMu.Unlock()

		if len(changed) == 0 && len(deleted) == 0 {
			continue
		}

		chunk := &pb.FileChunk{
			MountId: strconv.Itoa(i),
			Eof:     true,
			Deleted: deleted,
		}
		if len(changed) > 0 {
			r, err := volume.PackFiles(m.remotePath, changed)
			if err != nil {
				continue
			}
			data, err := io.ReadAll(r)
			if err != nil {
				continue
			}
			chunk.Data = data
		}

		sendMu.Lock()
		_ = stream.Send(&pb.ExecResponse{
			Response: &pb.ExecResponse_Download{Download: chunk},
		})
		sendMu.Unlock()

		mountsMu.Lock()
		snap, err := volume.Snapshot(m.remotePath)
		if err == nil {
			m.snapshot = snap
		}
		mountsMu.Unlock()
	}
}

// handleUpload processes a mid-session upload chunk from the client:
// extracts tar data and deletes listed files, then updates the snapshot.
func handleUpload(chunk *pb.FileChunk, mounts []mountInfo, mu *sync.Mutex) {
	if !chunk.Eof {
		return
	}
	idx, err := strconv.Atoi(chunk.MountId)
	if err != nil || idx >= len(mounts) {
		return
	}
	m := &mounts[idx]
	if len(chunk.Data) > 0 {
		volume.Unpack(bytes.NewReader(chunk.Data), m.remotePath)
	}
	for _, rel := range chunk.Deleted {
		os.Remove(filepath.Join(m.remotePath, rel))
	}
	mu.Lock()
	snap, err := volume.Snapshot(m.remotePath)
	if err == nil {
		m.snapshot = snap
	}
	mu.Unlock()
}

func (s *ExecServer) execPTY(
	stream grpc.BidiStreamingServer[pb.ExecRequest, pb.ExecResponse],
	log *clog.Logger,
	cmd *exec.Cmd,
	wsProto *pb.WindowSize,
	mounts []mountInfo,
	wsName string, wsPersist []string,
) error {
	ptmx, err := pty.StartWithSize(cmd, &pty.Winsize{
		Rows: uint16(wsProto.Rows),
		Cols: uint16(wsProto.Cols),
	})
	if err != nil {
		return status.Errorf(codes.Internal, "starting command with pty: %v", err)
	}
	defer ptmx.Close()

	var sendMu sync.Mutex
	var mountsMu sync.Mutex

	// Periodic volume sync.
	var stopSync chan struct{}
	if len(mounts) > 0 {
		stopSync = make(chan struct{})
		go func() {
			ticker := time.NewTicker(volume.SyncInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					syncMounts(stream, &sendMu, &mountsMu, mounts)
				case <-stopSync:
					return
				}
			}
		}()
	}

	// Stream PTY output to client as stdout (stderr is merged in PTY mode).
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		streamOutput(stream, &sendMu, ptmx, func(data []byte) *pb.ExecResponse {
			return &pb.ExecResponse{Response: &pb.ExecResponse_Stdout{Stdout: data}}
		})
	}()

	// Read stdin/signals/resize/uploads from client.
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
			case *pb.ExecRequest_Upload:
				handleUpload(v.Upload, mounts, &mountsMu)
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

	// Stop periodic sync and do a final sync.
	if stopSync != nil {
		close(stopSync)
		syncMounts(stream, &sendMu, &mountsMu, mounts)
	}

	// Save workspace to GCS before sending exit status.
	if wsName != "" && s.store != nil {
		stream.Send(&pb.ExecResponse{
			Response: &pb.ExecResponse_Stderr{Stderr: []byte("Saving workspace " + wsName + "...\r\n")},
		})
		if err := s.store.Save(stream.Context(), wsName, wsPersist); err != nil {
			log.Warnf("saving workspace: %v", err)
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
	mounts []mountInfo,
	wsName string, wsPersist []string,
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
	var mountsMu sync.Mutex

	// Periodic volume sync.
	var stopSync chan struct{}
	if len(mounts) > 0 {
		stopSync = make(chan struct{})
		go func() {
			ticker := time.NewTicker(volume.SyncInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					syncMounts(stream, &sendMu, &mountsMu, mounts)
				case <-stopSync:
					return
				}
			}
		}()
	}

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

	// Read stdin/signals/uploads from client in the background.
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
			case *pb.ExecRequest_Upload:
				handleUpload(v.Upload, mounts, &mountsMu)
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

	// Stop periodic sync and do a final sync.
	if stopSync != nil {
		close(stopSync)
		syncMounts(stream, &sendMu, &mountsMu, mounts)
	}

	// Save workspace to GCS before sending exit status.
	if wsName != "" && s.store != nil {
		stream.Send(&pb.ExecResponse{
			Response: &pb.ExecResponse_Stderr{Stderr: []byte("Saving workspace " + wsName + "...\r\n")},
		})
		if err := s.store.Save(stream.Context(), wsName, wsPersist); err != nil {
			log.Warnf("saving workspace: %v", err)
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
