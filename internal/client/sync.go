package client

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	pb "github.com/imjasonh/crush/gen/crush/v1"
	"github.com/imjasonh/crush/internal/volume"
	"google.golang.org/grpc"
)

// SyncState tracks local mount snapshots for bidirectional sync.
type SyncState struct {
	Mounts []Mount
	mu     sync.Mutex
	snaps  []map[string]time.Time
}

// NewSyncState takes initial snapshots of all local mount paths.
func NewSyncState(mounts []Mount) *SyncState {
	snaps := make([]map[string]time.Time, len(mounts))
	for i, m := range mounts {
		snap, _ := volume.Snapshot(m.LocalPath)
		snaps[i] = snap
	}
	return &SyncState{Mounts: mounts, snaps: snaps}
}

// SyncLocal checks for local changes and sends incremental uploads.
func (s *SyncState) SyncLocal(
	stream grpc.BidiStreamingClient[pb.ExecRequest, pb.ExecResponse],
	sendMu *sync.Mutex,
) {
	for i, m := range s.Mounts {
		s.mu.Lock()
		changed, err := volume.Changed(m.LocalPath, s.snaps[i])
		if err != nil {
			s.mu.Unlock()
			continue
		}
		deleted := volume.Deleted(m.LocalPath, s.snaps[i])
		s.mu.Unlock()

		if len(changed) == 0 && len(deleted) == 0 {
			continue
		}

		chunk := &pb.FileChunk{
			MountId: strconv.Itoa(i),
			Eof:     true,
			Deleted: deleted,
		}
		if len(changed) > 0 {
			r, err := volume.PackFiles(m.LocalPath, changed)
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
		_ = stream.Send(&pb.ExecRequest{
			Request: &pb.ExecRequest_Upload{Upload: chunk},
		})
		sendMu.Unlock()

		s.mu.Lock()
		snap, err := volume.Snapshot(m.LocalPath)
		if err == nil {
			s.snaps[i] = snap
		}
		s.mu.Unlock()
	}
}

// HandleDownload processes a completed download chunk: extracts tar data
// and deletes listed files locally, then updates the snapshot to prevent
// re-uploading the same changes.
func (s *SyncState) HandleDownload(mountID string, data *bytes.Buffer, deleted []string) {
	idx, err := strconv.Atoi(mountID)
	if err != nil || idx >= len(s.Mounts) {
		return
	}
	localPath := s.Mounts[idx].LocalPath
	if data.Len() > 0 {
		volume.Unpack(data, localPath)
	}
	for _, rel := range deleted {
		os.Remove(filepath.Join(localPath, rel))
	}
	s.mu.Lock()
	snap, err := volume.Snapshot(localPath)
	if err == nil {
		s.snaps[idx] = snap
	}
	s.mu.Unlock()
}
