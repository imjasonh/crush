# crush

Remote shell on Cloud Run. Connects to a Cloud Run service over gRPC
and gives you an interactive bash session with a PTY, or runs a
one-shot command.

Each connection gets a fresh container instance. The shell prompt shows
remaining request time so you know when Cloud Run will kill the connection.

## Install

```
go install github.com/imjasonh/crush/cmd/crush@latest
```

## Usage

Set `CRUSH_SERVICE` to your Cloud Run service's host, or pass `--service`:

```
# Interactive shell
crush --service crush-xxxxx-ue.a.run.app

# One-shot command
crush --service crush-xxxxx-ue.a.run.app -- ls -la
```

For local testing against a server without TLS:

```
crush --service localhost:8080 --insecure
```

## Deploy

Requires [ko](https://ko.build), [apko](https://github.com/chainguard-dev/apko),
and gcloud.

```
./deploy.sh
```

This builds a base image with bash and apk-tools using apko, then builds
the server with ko on top of it, and deploys to Cloud Run.

Set `PROJECT` and `REGION` to override defaults.

A minimal set of packages is installed by default.
To install additional packages, edit the [`base.yaml`](./base.yaml) file.

## Architecture

The server exposes a bidirectional gRPC streaming RPC (`ExecService.Exec`).
The client sends a `StartRequest` with the command and optional PTY size,
then streams stdin/signals/resize events. The server streams back
stdout/stderr and an exit status.

Cloud Run environments have no persistent storage, and the disk is ephemeral,
backed by an in-memory filesystem. File writes count toward the memory limit.

By default the service has 1 CPU and 512MB memory, but it can be increased
by setting the `MEMORY` and `CPU` environment variables when running
`deploy.sh`.

Each server instance handles exactly one Exec call, then gracefully stops
so Cloud Run replaces it on the next request.

Requests require GCP authorization, e.g., using `gcloud auth login`.
Users can be granted access via IAM roles.

The default timeout is 5 minutes, but it can be increased by setting the
`TIMEOUT` environment variable when running `deploy.sh`. The max timeout
is 1 hour.

Cloud Run pricing for the service is roughly $0.0015 per minute, or $0.09
per hour, billed per second.
