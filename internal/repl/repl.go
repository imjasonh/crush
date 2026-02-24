package repl

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	pb "github.com/imjasonh/crush/gen/crush/v1"
	"github.com/imjasonh/crush/internal/client"
	"github.com/imjasonh/crush/internal/volume"
	"golang.org/x/term"
)

// Run starts an interactive REPL over a single long-lived Exec stream
// running the user's shell with a PTY. The local terminal is put into
// raw mode so that arrow keys, tab completion, Ctrl+R, etc. work.
func Run(ctx context.Context, cli pb.ExecServiceClient, extraEnv map[string]string, mounts []client.Mount, network *pb.NetworkPolicy, workspace string, persist []string) error {
	// Put the local terminal into raw mode so keystrokes are forwarded
	// verbatim (arrow keys, Ctrl sequences, etc.).
	fd := int(os.Stdin.Fd())
	oldState, err := term.MakeRaw(fd)
	if err != nil {
		return fmt.Errorf("setting raw mode: %w", err)
	}
	defer term.Restore(fd, oldState)

	cols, rows, err := term.GetSize(fd)
	if err != nil {
		return fmt.Errorf("getting terminal size: %w", err)
	}

	stream, err := cli.Exec(ctx)
	if err != nil {
		return fmt.Errorf("opening exec stream: %w", err)
	}

	// Start a shell on the remote with a PTY.
	env := map[string]string{
		"TERM": os.Getenv("TERM"),
		"PS1":  `\w $(/ko-app/server remaining)\$ `,
	}
	if env["TERM"] == "" {
		env["TERM"] = "xterm"
	}
	for k, v := range extraEnv {
		env[k] = v
	}

	var protoVolumes []*pb.VolumeMount
	for _, m := range mounts {
		protoVolumes = append(protoVolumes, &pb.VolumeMount{RemotePath: m.RemotePath})
	}

	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command: []string{"bash", "-i"},
			Env:     env,
			Pty: &pb.WindowSize{
				Rows: uint32(rows),
				Cols: uint32(cols),
			},
			Volumes:   protoVolumes,
			Network:   network,
			Workspace: workspace,
			Persist:   persist,
		}},
	}); err != nil {
		return fmt.Errorf("sending start request: %w", err)
	}

	// Upload volume contents.
	if err := client.SendUploads(stream, mounts); err != nil {
		return fmt.Errorf("uploading volumes: %w", err)
	}

	ss := client.NewSyncState(mounts)
	var sendMu sync.Mutex

	// Periodic local→remote sync.
	stopSync := make(chan struct{})
	defer close(stopSync)
	if len(mounts) > 0 {
		go func() {
			ticker := time.NewTicker(volume.SyncInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					ss.SyncLocal(stream, &sendMu)
				case <-stopSync:
					return
				}
			}
		}()
	}

	// Forward SIGINT to the remote process.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT)
	defer signal.Stop(sigCh)
	go func() {
		for range sigCh {
			sendMu.Lock()
			_ = stream.Send(&pb.ExecRequest{
				Request: &pb.ExecRequest_Signal{Signal: pb.Signal_SIGNAL_INT},
			})
			sendMu.Unlock()
		}
	}()

	// Forward SIGWINCH (terminal resize) to the remote PTY.
	winchCh := make(chan os.Signal, 1)
	signal.Notify(winchCh, syscall.SIGWINCH)
	defer signal.Stop(winchCh)
	go func() {
		for range winchCh {
			c, r, err := term.GetSize(fd)
			if err != nil {
				continue
			}
			sendMu.Lock()
			_ = stream.Send(&pb.ExecRequest{
				Request: &pb.ExecRequest_Resize{Resize: &pb.WindowSize{
					Rows: uint32(r),
					Cols: uint32(c),
				}},
			})
			sendMu.Unlock()
		}
	}()

	// Read responses and write to local stdout/stderr.
	done := make(chan error, 1)
	dlBufs := make(map[string]*bytes.Buffer)
	go func() {
		for {
			resp, err := stream.Recv()
			if err == io.EOF {
				done <- nil
				return
			}
			if err != nil {
				done <- err
				return
			}
			switch v := resp.Response.(type) {
			case *pb.ExecResponse_Stdout:
				os.Stdout.Write(v.Stdout)
			case *pb.ExecResponse_Stderr:
				os.Stderr.Write(v.Stderr)
			case *pb.ExecResponse_Download:
				buf, ok := dlBufs[v.Download.MountId]
				if !ok {
					buf = &bytes.Buffer{}
					dlBufs[v.Download.MountId] = buf
				}
				buf.Write(v.Download.Data)
				if v.Download.Eof {
					ss.HandleDownload(v.Download.MountId, buf, v.Download.Deleted)
					delete(dlBufs, v.Download.MountId)
				}
			case *pb.ExecResponse_ExitStatus:
				done <- nil
				return
			}
		}
	}()

	// Forward raw stdin bytes to the remote.
	go func() {
		buf := make([]byte, 32*1024)
		for {
			n, err := os.Stdin.Read(buf)
			if n > 0 {
				data := make([]byte, n)
				copy(data, buf[:n])
				sendMu.Lock()
				sendErr := stream.Send(&pb.ExecRequest{
					Request: &pb.ExecRequest_Stdin{Stdin: data},
				})
				sendMu.Unlock()
				if sendErr != nil {
					return
				}
			}
			if err != nil {
				sendMu.Lock()
				stream.CloseSend()
				sendMu.Unlock()
				return
			}
		}
	}()

	return <-done
}
