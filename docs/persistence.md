# Workspace Persistence

crush can persist designated filesystem paths across ephemeral Cloud Run
sessions using GCS. This lets you keep files in `/root`, `/workspace`, or
any other path between connections.

## Configuration

In `crush.toml`:

```toml
[workspace]
name = "myproject"
persist = ["/root", "/workspace"]
```

Or override the name with a flag:

```
crush --workspace myproject
```

The server must have `CRUSH_BUCKET` set. `deploy.sh` handles this
automatically.

## Session lifecycle

1. Client sends `workspace` and `persist` in the gRPC `StartRequest`.
2. Server validates the workspace name and persist paths.
3. Server acquires an advisory GCS lock (`locks/{name}.lock`).
4. Server downloads and extracts workspace data to the persist paths.
5. Volume uploads, firewall, and command execution proceed normally.
6. After the command exits and final volume sync completes, the server
   saves changed files back to GCS.
7. Server releases the lock.
8. Exit status is sent to the client.

The client sees "Loading workspace ..." and "Saving workspace ..." messages
on stderr during steps 4 and 6.

## GCS storage layout

All objects live under a configurable bucket (`CRUSH_BUCKET`):

```
workspaces/{name}/
  base.tar.gz       # Full snapshot of all persist paths
  delta.tar.gz      # Incremental changes since base (optional)
  manifest.json     # SHA-256 checksums of all persisted files
locks/
  {name}.lock       # Advisory lock (JSON with created_at timestamp)
```

### manifest.json

Maps absolute file paths to their SHA-256 checksum and size:

```json
{
  "/root/.bashrc": {"sha256": "abc123...", "size": 412},
  "/workspace/main.go": {"sha256": "def456...", "size": 1024}
}
```

The manifest is used to diff the filesystem after a session and determine
which files changed, were added, or were deleted.

### base.tar.gz

A full tar archive of all persist paths using absolute paths. Extracting
it to `/` restores the workspace. Written on first save, or when a
rebase is triggered.

### delta.tar.gz

An incremental tar containing only files that changed since the base,
plus whiteout entries for deleted files. Written when an existing base
exists and no prior delta was applied during load.

## Incremental saves

On save, the server:

1. Walks all persist paths and computes SHA-256 checksums (the "current"
   manifest).
2. Diffs against the manifest from load time.
3. If nothing changed, skips the upload entirely.
4. If a delta was applied during load (meaning there were already two
   layers), writes a fresh `base.tar.gz` (rebase) and deletes the old
   delta.
5. Otherwise, writes a `delta.tar.gz` with changed files and whiteout
   entries for deletions.
6. Writes the updated `manifest.json`.

This keeps the common case (small edits on top of a large workspace)
fast and cheap, while preventing unbounded delta accumulation by
rebasing when a delta already exists.

### Rebase triggers

A full `base.tar.gz` rewrite happens when:

- The workspace is brand new (no prior manifest).
- A delta was applied during the most recent load (the existing layout
  already had base + delta, so another delta would create three layers).

## Handling deletions (whiteouts)

Deleted files are represented in `delta.tar.gz` using the OCI/Docker
whiteout convention: a 0-byte file named `.wh.<basename>` in the same
directory as the deleted file.

For example, deleting `/workspace/old.txt` produces a tar entry:

```
/workspace/.wh.old.txt   (0 bytes)
```

During load, `UnpackWhiteout` processes these entries by removing the
target file instead of extracting the whiteout marker. Regular files
in the same tar are extracted normally.

Whiteouts for files that don't exist on disk are silently ignored.

## Locking

Each workspace has an advisory lock at `locks/{name}.lock` in GCS.
The lock is a JSON object:

```json
{"created_at": "2024-01-15T10:30:00Z"}
```

### Lock acquisition

The lock is created using GCS generation-based preconditions
(`IfGenerationMatch(0)` / `DoesNotExist`), which provides atomic
compare-and-swap semantics. If the object already exists, the write
fails with HTTP 412.

### Stale lock breaking

If a lock exists when a new session tries to connect, the server reads
the lock's `created_at` timestamp. If it's older than 1 hour, the lock
is considered stale (likely from a crashed session) and is automatically
broken. The server deletes the stale lock using its generation number
to prevent races, then retries acquisition.

### Lock release

The lock is released via `context.WithoutCancel` to ensure the GCS
DELETE succeeds even after the gRPC stream is cancelled during server
shutdown. The release is deferred immediately after acquisition so it
runs regardless of how the session ends.

## Workspace name validation

Names must match `^[a-zA-Z0-9_-]+$`. No dots, slashes, spaces, or
empty strings.

## Limitations

- **Persist paths must be absolute** (e.g. `/root`, not `~/`).
- **Memory pressure.** Workspace data lives in the Cloud Run instance's
  tmpfs. Large workspaces consume memory and can cause OOM kills.
- **Save failures lose data.** If the session times out before save
  completes, changes from that session are lost. The lock goes stale
  and is auto-broken on the next connection.
- **One session at a time.** A second connection to a locked workspace
  gets a `FailedPrecondition` error. Wait for the other session to end
  or for the lock to go stale (1 hour).
- **No merge.** If volume mounts and workspace persist paths overlap,
  the final filesystem state is what gets saved.
- **Crash recovery.** If the server crashes, the lock goes stale and is
  broken after 1 hour. Any unsaved changes are lost.
