# crush (Cloud RUn SHell)

Remote ephemeral sandboxed shell environment on Cloud Run.

Connects to a Cloud Run service over gRPC
and gives you an interactive bash session with a PTY, or runs a
one-shot command.

Each connection gets a fresh container instance. The shell prompt shows
remaining request time so you know when Cloud Run will kill the connection.

The environment can be customized by editing the [`base.yaml`](./base.yaml)
file to install other packages.

## Deploy the service

Requires [ko](https://ko.build), [apko](https://github.com/chainguard-dev/apko),
and gcloud.

```
./deploy.sh
```

This builds a base image with basic tools using apko, then builds
the server with ko on top of it, and deploys to Cloud Run.

Set `PROJECT` and `REGION` to override defaults.

## Install the client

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

## Architecture

The server exposes a bidirectional gRPC streaming RPC (`ExecService.Exec`).
The client sends a `StartRequest` with the command and optional PTY size,
then streams stdin/signals/resize events. The server streams back
stdout/stderr and an exit status.

Cloud Run environments have no persistent storage, and the disk is ephemeral,
backed by an in-memory filesystem. File writes count toward the memory limit.
When the instance OOMs, the connection is closed immediately.

By default the service has 1 CPU and 512MB memory, but it can be increased
by setting the `MEMORY` and `CPU` environment variables when running
`deploy.sh`.

Each server instance handles exactly one Exec call, then gracefully stops
so Cloud Run replaces it on the next request.

Requests require GCP authorization, e.g., using `gcloud auth login --update-adc`.
Users can be granted access via IAM roles -- they'll need Cloud Run Invoker

The default timeout is 5 minutes, but it can be increased by setting the
`TIMEOUT` environment variable when running `deploy.sh`. The max timeout
is 1 hour.

Cloud Run pricing for the service is roughly $0.0015 per minute, or $0.09
per hour, billed per second.

## Future Work

- Log sessions to GCP Logging or somewhere
- Run in multipler regions with GCLB so you always get a nearby instance
- Persisted sessions to Cloud Storage or another storage service
- Run as a less-permissioned GCP SA
