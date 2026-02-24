package client

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strconv"
	"sync"
	"time"

	pb "github.com/imjasonh/crush/gen/crush/v1"
	"github.com/imjasonh/crush/internal/auth"
	"github.com/imjasonh/crush/internal/volume"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

type Options struct {
	Service  string
	Insecure bool
}

// Mount represents a local:remote volume mapping.
type Mount struct {
	LocalPath  string
	RemotePath string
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
func Run(ctx context.Context, client pb.ExecServiceClient, command []string, env map[string]string, mounts []Mount, network *pb.NetworkPolicy, workspace string, persist []string, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
	stream, err := client.Exec(ctx)
	if err != nil {
		return -1, fmt.Errorf("opening exec stream: %w", err)
	}

	var protoVolumes []*pb.VolumeMount
	for _, m := range mounts {
		protoVolumes = append(protoVolumes, &pb.VolumeMount{RemotePath: m.RemotePath})
	}

	if err := stream.Send(&pb.ExecRequest{
		Request: &pb.ExecRequest_Start{Start: &pb.StartRequest{
			Command:   command,
			Env:       env,
			Volumes:   protoVolumes,
			Network:   network,
			Workspace: workspace,
			Persist:   persist,
		}},
	}); err != nil {
		return -1, fmt.Errorf("sending start request: %w", err)
	}

	// Upload volume contents.
	if err := SendUploads(stream, mounts); err != nil {
		return -1, fmt.Errorf("uploading volumes: %w", err)
	}

	ss := NewSyncState(mounts)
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
				return
			}
		}
	}()

	// Receive responses.
	exitCode := -1
	dlBufs := make(map[string]*bytes.Buffer)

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
			exitCode = int(v.ExitStatus.Code)
		}
	}

	return exitCode, nil
}

// SendUploads tars each local mount path and streams it as FileChunk uploads.
func SendUploads(stream grpc.BidiStreamingClient[pb.ExecRequest, pb.ExecResponse], mounts []Mount) error {
	for i, m := range mounts {
		id := strconv.Itoa(i)
		r, err := volume.Pack(m.LocalPath)
		if err != nil {
			return fmt.Errorf("packing %s: %w", m.LocalPath, err)
		}
		buf := make([]byte, 32*1024)
		for {
			n, err := r.Read(buf)
			if n > 0 {
				data := make([]byte, n)
				copy(data, buf[:n])
				if sendErr := stream.Send(&pb.ExecRequest{
					Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{
						MountId: id,
						Data:    data,
					}},
				}); sendErr != nil {
					return sendErr
				}
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
		}
		// Send EOF marker.
		if err := stream.Send(&pb.ExecRequest{
			Request: &pb.ExecRequest_Upload{Upload: &pb.FileChunk{
				MountId: id,
				Eof:     true,
			}},
		}); err != nil {
			return err
		}
	}
	return nil
}
