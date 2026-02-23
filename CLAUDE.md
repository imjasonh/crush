# crush

Remote shell over Cloud Run via gRPC.

## Build & Test

```
go build ./...
go test ./...
```

## Deploy

```
./deploy.sh
```

Builds a base image with apko (`base.yaml`), then builds the Go server
with ko using that base, and deploys to Cloud Run.

## Project layout

- `cmd/crush/` -- CLI client. Interactive REPL (no args) or one-shot command.
- `cmd/server/` -- gRPC server for Cloud Run. Also has a `remaining` subcommand
  used by PS1 to print time left in the request.
- `internal/server/` -- Server implementation. One Exec per instance lifetime,
  then graceful stop. Supports PTY and pipe modes.
- `internal/client/` -- Client-side gRPC helpers (dial, run one-shot commands, volume sync).
- `internal/repl/` -- Interactive shell: raw terminal, PTY, signal forwarding.
- `internal/volume/` -- Tar/untar and mtime-based change detection for volume sync.
- `internal/auth/` -- Google ID token auth (idtoken or gcloud fallback).
- `proto/crush/v1/exec.proto` -- Service definition. Regenerate with `buf generate`.

## Key details

- Server reads `CLOUD_RUN_TIMEOUT_SECONDS` at RPC time and passes
  `CRUSH_DEADLINE` (Unix timestamp) to child processes. The `remaining`
  subcommand reads this to show countdown in PS1.
- Each server instance serves exactly one Exec, then calls GracefulStop.
  A `sync.Once` guard rejects concurrent/subsequent calls.
- The REPL puts the local terminal in raw mode and forwards everything
  over gRPC. Signals (INT, TERM, KILL) and window resizes are forwarded.
- Base image is built with apko from `base.yaml` (bash + apk-tools + wolfi-base).
  Server is built with ko. Deploy script wires them together via `KO_DEFAULTBASEIMAGE`.

## Volume sync architecture

Volume mounts (`-v local:remote`) use bidirectional mtime-based sync:

- `internal/volume/` -- tar/untar helpers and mtime snapshot/diff logic.
  `Snapshot` records mtimes, `Changed` finds newer/new files, `Deleted`
  finds files removed since the snapshot. `Pack`/`PackFiles`/`Unpack`
  handle tar encoding.
- `internal/client/sync.go` -- `SyncState` manages local snapshots with
  a mutex. `SyncLocal` polls for local changes and streams incremental
  uploads. `HandleDownload` processes incoming server downloads and
  updates the snapshot (bounce-back prevention).
- Server (`internal/server/server.go`) -- `syncMounts` polls remote
  mounts and sends download chunks. `handleUpload` processes mid-session
  uploads from the client. Both use `mountsMu` to protect snapshots.
- Proto (`FileChunk`) carries tar data + deleted file list in both
  directions. `mount_id` is the string index into `StartRequest.volumes`.

Sync flow: initial upload → command starts → 500ms polling in both
directions → final server sync → exit status. Both sides re-snapshot
after applying changes to prevent echoing the same changes back.

Conflict model: last-write-wins with no merge. See README for full
limitations and data loss risks.
