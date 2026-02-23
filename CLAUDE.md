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
- `internal/client/` -- Client-side gRPC helpers (dial, run one-shot commands).
- `internal/repl/` -- Interactive shell: raw terminal, PTY, signal forwarding.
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
