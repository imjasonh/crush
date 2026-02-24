package workspace

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/chainguard-dev/clog"
	"google.golang.org/api/googleapi"
)

var nameRe = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

// staleLockAge is the duration after which a lock is considered stale
// and can be broken by another session.
const staleLockAge = 1 * time.Hour

type lockInfo struct {
	CreatedAt time.Time `json:"created_at"`
}

// FileEntry records the checksum and size of a file in a workspace manifest.
type FileEntry struct {
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

// Manifest maps absolute file paths to their checksums at save time.
type Manifest map[string]FileEntry

// Store manages workspace persistence in GCS.
type Store struct {
	bucket *storage.BucketHandle

	// loaded is the manifest from the most recent Load call.
	// Save diffs the filesystem against this to determine changes.
	loaded Manifest

	// hadDelta tracks whether a delta.tar.gz was applied during Load,
	// signaling that Save should rebase (write a fresh base).
	hadDelta bool
}

// New creates a Store backed by the given GCS bucket.
func New(ctx context.Context, bucket string) (*Store, error) {
	client, err := storage.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("creating storage client: %w", err)
	}
	return &Store{bucket: client.Bucket(bucket)}, nil
}

// ValidateName checks that a workspace name contains only safe characters.
func ValidateName(name string) error {
	if !nameRe.MatchString(name) {
		return fmt.Errorf("workspace name %q must match %s", name, nameRe.String())
	}
	return nil
}

// Lock acquires an advisory lock for the named workspace.
// Returns an unlock function that must be called to release the lock.
// If the lock is held by another session but is stale (>1h), it is
// broken automatically.
func (s *Store) Lock(ctx context.Context, name string) (unlock func(ctx context.Context) error, err error) {
	log := clog.FromContext(ctx)
	obj := s.bucket.Object("locks/" + name + ".lock")

	info := lockInfo{CreatedAt: time.Now()}
	data, err := json.Marshal(info)
	if err != nil {
		return nil, fmt.Errorf("marshaling lock info: %w", err)
	}

	gen, err := s.tryWriteLock(ctx, obj, data)
	if err == nil {
		return s.unlockFunc(obj, gen), nil
	}

	// Lock exists — check if stale.
	var apiErr *googleapi.Error
	if !errors.As(err, &apiErr) || apiErr.Code != 412 {
		return nil, fmt.Errorf("acquiring lock: %w", err)
	}

	log.Warnf("workspace %q is locked, checking for stale lock", name)
	attrs, err := obj.Attrs(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading lock attrs: %w", err)
	}

	var existing lockInfo
	r, err := obj.NewReader(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading lock: %w", err)
	}
	json.NewDecoder(r).Decode(&existing)
	r.Close()

	if time.Since(existing.CreatedAt) < staleLockAge {
		return nil, fmt.Errorf("workspace %q is locked (since %s)", name, existing.CreatedAt.Format(time.RFC3339))
	}

	// Stale lock — break it.
	log.Warnf("breaking stale lock for workspace %q (created %s)", name, existing.CreatedAt.Format(time.RFC3339))
	if err := obj.If(storage.Conditions{GenerationMatch: attrs.Generation}).Delete(ctx); err != nil {
		return nil, fmt.Errorf("breaking stale lock: %w", err)
	}

	// Retry once.
	gen, err = s.tryWriteLock(ctx, obj, data)
	if err != nil {
		return nil, fmt.Errorf("acquiring lock after breaking stale: %w", err)
	}
	return s.unlockFunc(obj, gen), nil
}

func (s *Store) tryWriteLock(ctx context.Context, obj *storage.ObjectHandle, data []byte) (int64, error) {
	w := obj.If(storage.Conditions{DoesNotExist: true}).NewWriter(ctx)
	w.ContentType = "application/json"
	if _, err := w.Write(data); err != nil {
		w.Close()
		return 0, err
	}
	if err := w.Close(); err != nil {
		return 0, err
	}
	return w.Attrs().Generation, nil
}

func (s *Store) unlockFunc(obj *storage.ObjectHandle, gen int64) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		return obj.If(storage.Conditions{GenerationMatch: gen}).Delete(ctx)
	}
}

// prefix returns the GCS object prefix for a workspace.
func (s *Store) prefix(name string) string {
	return "workspaces/" + name + "/"
}

// Load downloads and extracts the workspace data.
// It reads the manifest, then applies base.tar.gz and any delta.tar.gz.
// If the workspace doesn't exist yet, this is a no-op.
func (s *Store) Load(ctx context.Context, name string, paths []string) error {
	log := clog.FromContext(ctx)
	pfx := s.prefix(name)

	// Load manifest.
	manifest, err := s.loadManifest(ctx, pfx)
	if err != nil {
		return err
	}
	if manifest == nil {
		log.Infof("workspace %q: no existing data, starting fresh", name)
		s.loaded = nil
		return nil
	}
	s.loaded = manifest

	// Extract base.
	if err := s.extractObject(ctx, pfx+"base.tar.gz"); err != nil {
		return fmt.Errorf("extracting base: %w", err)
	}

	// Extract delta if it exists.
	err = s.extractObject(ctx, pfx+"delta.tar.gz")
	if err != nil && !errors.Is(err, storage.ErrObjectNotExist) {
		return fmt.Errorf("extracting delta: %w", err)
	}
	s.hadDelta = err == nil

	log.Infof("workspace %q: loaded (%d files)", name, len(manifest))
	return nil
}

func (s *Store) loadManifest(ctx context.Context, pfx string) (Manifest, error) {
	obj := s.bucket.Object(pfx + "manifest.json")
	r, err := obj.NewReader(ctx)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading manifest: %w", err)
	}
	defer r.Close()
	var m Manifest
	if err := json.NewDecoder(r).Decode(&m); err != nil {
		return nil, fmt.Errorf("decoding manifest: %w", err)
	}
	return m, nil
}

func (s *Store) extractObject(ctx context.Context, objName string) error {
	r, err := s.bucket.Object(objName).NewReader(ctx)
	if err != nil {
		return err
	}
	defer r.Close()
	gr, err := gzip.NewReader(r)
	if err != nil {
		return fmt.Errorf("decompressing: %w", err)
	}
	defer gr.Close()
	return UnpackWhiteout(gr, "/")
}

// whiteoutPrefix is the OCI/Docker whiteout marker prefix.
// A tar entry named ".wh.<basename>" in a directory signals that
// <basename> should be deleted from that directory.
const whiteoutPrefix = ".wh."

// UnpackWhiteout extracts a tar stream to dest, processing whiteout
// entries as deletions instead of extracting them.
func UnpackWhiteout(r io.Reader, dest string) error {
	tr := tar.NewReader(r)
	for {
		header, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("reading tar: %w", err)
		}

		base := filepath.Base(header.Name)
		if strings.HasPrefix(base, whiteoutPrefix) {
			// Whiteout entry: delete the target file.
			target := filepath.Join(dest, filepath.Dir(header.Name), strings.TrimPrefix(base, whiteoutPrefix))
			os.RemoveAll(target)
			continue
		}

		target := filepath.Join(dest, header.Name)
		switch header.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, os.FileMode(header.Mode)); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, os.FileMode(header.Mode))
			if err != nil {
				return err
			}
			if _, err := io.Copy(f, tr); err != nil {
				f.Close()
				return err
			}
			f.Close()
		}
	}
}

// Save computes changes since Load and uploads them to GCS.
//
// If no files changed, nothing is uploaded.
// If a delta was applied during Load or there's no existing baseline,
// a full base.tar.gz is written (rebase). Otherwise a delta.tar.gz
// is written containing changed files and whiteout entries for deletions.
func (s *Store) Save(ctx context.Context, name string, paths []string) error {
	log := clog.FromContext(ctx)
	pfx := s.prefix(name)

	// Scan current filesystem state.
	current, err := buildManifest(paths)
	if err != nil {
		return fmt.Errorf("scanning filesystem: %w", err)
	}

	changed, deleted := diffManifest(s.loaded, current)
	if len(changed) == 0 && len(deleted) == 0 {
		log.Infof("workspace %q: no changes, skipping save", name)
		return nil
	}
	log.Infof("workspace %q: %d changed, %d deleted", name, len(changed), len(deleted))

	// Rebase when there's no prior baseline or a delta was applied
	// during load (to prevent unbounded delta accumulation).
	rebase := s.loaded == nil || s.hadDelta

	if rebase {
		if err := s.writeFullBase(ctx, pfx, paths, log); err != nil {
			return err
		}
		// Clean up any old delta after rebase.
		s.bucket.Object(pfx + "delta.tar.gz").Delete(ctx)
	} else {
		if err := s.writeDelta(ctx, pfx, changed, deleted); err != nil {
			return err
		}
	}

	// Write updated manifest.
	if err := s.writeManifest(ctx, pfx, current); err != nil {
		return fmt.Errorf("writing manifest: %w", err)
	}

	log.Infof("workspace %q: saved (rebase=%v)", name, rebase)
	return nil
}

func (s *Store) writeFullBase(ctx context.Context, pfx string, paths []string, log *clog.Logger) error {
	obj := s.bucket.Object(pfx + "base.tar.gz")
	w := obj.NewWriter(ctx)
	w.ContentType = "application/gzip"
	gw := gzip.NewWriter(w)
	tw := tar.NewWriter(gw)

	for _, p := range paths {
		if err := addTree(tw, p); err != nil {
			log.Warnf("skipping %s: %v", p, err)
		}
	}

	if err := tw.Close(); err != nil {
		gw.Close()
		w.Close()
		return fmt.Errorf("closing tar: %w", err)
	}
	if err := gw.Close(); err != nil {
		w.Close()
		return fmt.Errorf("closing gzip: %w", err)
	}
	return w.Close()
}

func (s *Store) writeDelta(ctx context.Context, pfx string, changed, deleted []string) error {
	obj := s.bucket.Object(pfx + "delta.tar.gz")
	w := obj.NewWriter(ctx)
	w.ContentType = "application/gzip"
	gw := gzip.NewWriter(w)
	tw := tar.NewWriter(gw)

	for _, path := range changed {
		if err := addFileAbs(tw, path); err != nil {
			// File may have been removed between diff and write.
			continue
		}
	}

	// Write whiteout entries for deleted files.
	for _, path := range deleted {
		dir := filepath.Dir(path)
		base := filepath.Base(path)
		whiteout := filepath.Join(dir, whiteoutPrefix+base)
		tw.WriteHeader(&tar.Header{
			Name:     whiteout,
			Typeflag: tar.TypeReg,
			Size:     0,
		})
	}

	if err := tw.Close(); err != nil {
		gw.Close()
		w.Close()
		return fmt.Errorf("closing delta tar: %w", err)
	}
	if err := gw.Close(); err != nil {
		w.Close()
		return fmt.Errorf("closing delta gzip: %w", err)
	}
	return w.Close()
}

func (s *Store) writeManifest(ctx context.Context, pfx string, m Manifest) error {
	obj := s.bucket.Object(pfx + "manifest.json")
	w := obj.NewWriter(ctx)
	w.ContentType = "application/json"
	if err := json.NewEncoder(w).Encode(m); err != nil {
		w.Close()
		return err
	}
	return w.Close()
}

// buildManifest walks the persist paths and computes SHA-256 checksums.
func buildManifest(paths []string) (Manifest, error) {
	m := make(Manifest)
	for _, root := range paths {
		info, err := os.Stat(root)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		if !info.IsDir() {
			entry, err := hashFile(root)
			if err != nil {
				return nil, err
			}
			m[root] = entry
			continue
		}
		err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			entry, err := hashFile(p)
			if err != nil {
				return err
			}
			m[p] = entry
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return m, nil
}

func hashFile(path string) (FileEntry, error) {
	f, err := os.Open(path)
	if err != nil {
		return FileEntry{}, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return FileEntry{}, err
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return FileEntry{}, err
	}
	return FileEntry{
		SHA256: hex.EncodeToString(h.Sum(nil)),
		Size:   fi.Size(),
	}, nil
}

// diffManifest returns lists of changed/new files and deleted files.
func diffManifest(old, current Manifest) (changed, deleted []string) {
	for path, entry := range current {
		prev, ok := old[path]
		if !ok || prev.SHA256 != entry.SHA256 {
			changed = append(changed, path)
		}
	}
	for path := range old {
		if _, ok := current[path]; !ok {
			deleted = append(deleted, path)
		}
	}
	return changed, deleted
}

// addTree walks a path and adds all files to the tar writer using
// absolute paths (so they restore to the same location).
func addTree(tw *tar.Writer, root string) error {
	info, err := os.Stat(root)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return addFileAbs(tw, root)
	}
	return filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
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
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		defer f.Close()
		_, err = io.Copy(tw, f)
		return err
	})
}

func addFileAbs(tw *tar.Writer, path string) error {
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
