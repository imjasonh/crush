package workspace

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"os"
	"path/filepath"
	"testing"
)

func TestValidateName(t *testing.T) {
	valid := []string{"myproject", "my-project", "my_project", "ABC-123"}
	for _, name := range valid {
		if err := ValidateName(name); err != nil {
			t.Errorf("ValidateName(%q) = %v, want nil", name, err)
		}
	}

	invalid := []string{"", "my project", "my/project", "../escape", "a.b", "foo bar"}
	for _, name := range invalid {
		if err := ValidateName(name); err == nil {
			t.Errorf("ValidateName(%q) = nil, want error", name)
		}
	}
}

func TestBuildManifest(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "sub")
	os.MkdirAll(sub, 0o755)
	os.WriteFile(filepath.Join(dir, "a.txt"), []byte("hello"), 0o644)
	os.WriteFile(filepath.Join(sub, "b.txt"), []byte("world"), 0o644)

	m, err := buildManifest([]string{dir})
	if err != nil {
		t.Fatal(err)
	}
	if len(m) != 2 {
		t.Fatalf("got %d entries, want 2", len(m))
	}
	aKey := filepath.Join(dir, "a.txt")
	bKey := filepath.Join(sub, "b.txt")
	if m[aKey].Size != 5 {
		t.Errorf("a.txt size = %d, want 5", m[aKey].Size)
	}
	if m[bKey].Size != 5 {
		t.Errorf("b.txt size = %d, want 5", m[bKey].Size)
	}
	if m[aKey].SHA256 == "" {
		t.Error("a.txt SHA256 is empty")
	}
}

func TestBuildManifestMissingPath(t *testing.T) {
	m, err := buildManifest([]string{"/nonexistent/path"})
	if err != nil {
		t.Fatal(err)
	}
	if len(m) != 0 {
		t.Fatalf("got %d entries, want 0", len(m))
	}
}

func TestDiffManifest(t *testing.T) {
	old := Manifest{
		"/a": {SHA256: "aaa", Size: 1},
		"/b": {SHA256: "bbb", Size: 2},
		"/c": {SHA256: "ccc", Size: 3},
	}
	current := Manifest{
		"/a": {SHA256: "aaa", Size: 1}, // unchanged
		"/b": {SHA256: "BBB", Size: 2}, // changed
		"/d": {SHA256: "ddd", Size: 4}, // new
	}

	changed, deleted := diffManifest(old, current)

	changedSet := make(map[string]bool)
	for _, c := range changed {
		changedSet[c] = true
	}
	if !changedSet["/b"] {
		t.Error("/b should be in changed")
	}
	if !changedSet["/d"] {
		t.Error("/d should be in changed")
	}
	if changedSet["/a"] {
		t.Error("/a should not be in changed")
	}

	deletedSet := make(map[string]bool)
	for _, d := range deleted {
		deletedSet[d] = true
	}
	if !deletedSet["/c"] {
		t.Error("/c should be in deleted")
	}
	if len(deleted) != 1 {
		t.Errorf("got %d deleted, want 1", len(deleted))
	}
}

func TestDiffManifestNilOld(t *testing.T) {
	current := Manifest{
		"/a": {SHA256: "aaa", Size: 1},
	}
	changed, deleted := diffManifest(nil, current)
	if len(changed) != 1 {
		t.Errorf("got %d changed, want 1", len(changed))
	}
	if len(deleted) != 0 {
		t.Errorf("got %d deleted, want 0", len(deleted))
	}
}

func TestDiffManifestNoChanges(t *testing.T) {
	m := Manifest{
		"/a": {SHA256: "aaa", Size: 1},
	}
	changed, deleted := diffManifest(m, m)
	if len(changed) != 0 {
		t.Errorf("got %d changed, want 0", len(changed))
	}
	if len(deleted) != 0 {
		t.Errorf("got %d deleted, want 0", len(deleted))
	}
}

// makeTarGz creates a tar.gz containing the given entries.
// Each entry is a {name, content} pair. If content is empty, it creates
// a 0-byte file (used for whiteout entries).
func makeTarGz(t *testing.T, entries [][2]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	for _, e := range entries {
		name, content := e[0], e[1]
		tw.WriteHeader(&tar.Header{
			Name:     name,
			Typeflag: tar.TypeReg,
			Size:     int64(len(content)),
			Mode:     0o644,
		})
		tw.Write([]byte(content))
	}
	tw.Close()
	gw.Close()
	return buf.Bytes()
}

func TestUnpackWhiteoutDeletesFile(t *testing.T) {
	dir := t.TempDir()

	// Create a file that will be whited out.
	os.WriteFile(filepath.Join(dir, "target.txt"), []byte("doomed"), 0o644)

	// Create a tar with a whiteout entry for target.txt.
	data := makeTarGz(t, [][2]string{
		{filepath.Join(dir, ".wh.target.txt"), ""},
	})
	gr, _ := gzip.NewReader(bytes.NewReader(data))
	defer gr.Close()

	if err := UnpackWhiteout(gr, "/"); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Stat(filepath.Join(dir, "target.txt")); !os.IsNotExist(err) {
		t.Error("target.txt should have been deleted by whiteout")
	}
}

func TestUnpackWhiteoutWithRegularFiles(t *testing.T) {
	dir := t.TempDir()

	// Create files: keep.txt stays, remove.txt gets whited out, new.txt is added.
	os.WriteFile(filepath.Join(dir, "keep.txt"), []byte("keep"), 0o644)
	os.WriteFile(filepath.Join(dir, "remove.txt"), []byte("bye"), 0o644)

	data := makeTarGz(t, [][2]string{
		{filepath.Join(dir, "new.txt"), "hello"},
		{filepath.Join(dir, ".wh.remove.txt"), ""},
	})
	gr, _ := gzip.NewReader(bytes.NewReader(data))
	defer gr.Close()

	if err := UnpackWhiteout(gr, "/"); err != nil {
		t.Fatal(err)
	}

	// keep.txt should still exist (not in the tar, not whited out).
	if _, err := os.Stat(filepath.Join(dir, "keep.txt")); err != nil {
		t.Errorf("keep.txt should still exist: %v", err)
	}

	// remove.txt should be gone.
	if _, err := os.Stat(filepath.Join(dir, "remove.txt")); !os.IsNotExist(err) {
		t.Error("remove.txt should have been deleted")
	}

	// new.txt should be created.
	got, err := os.ReadFile(filepath.Join(dir, "new.txt"))
	if err != nil {
		t.Fatalf("new.txt should exist: %v", err)
	}
	if string(got) != "hello" {
		t.Errorf("new.txt = %q, want %q", string(got), "hello")
	}
}

func TestUnpackWhiteoutInSubdirectory(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "sub")
	os.MkdirAll(sub, 0o755)
	os.WriteFile(filepath.Join(sub, "nested.txt"), []byte("data"), 0o644)

	// Whiteout the nested file.
	data := makeTarGz(t, [][2]string{
		{filepath.Join(sub, ".wh.nested.txt"), ""},
	})
	gr, _ := gzip.NewReader(bytes.NewReader(data))
	defer gr.Close()

	if err := UnpackWhiteout(gr, "/"); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Stat(filepath.Join(sub, "nested.txt")); !os.IsNotExist(err) {
		t.Error("sub/nested.txt should have been deleted")
	}
}

func TestUnpackWhiteoutNonexistentTarget(t *testing.T) {
	dir := t.TempDir()

	// Whiteout a file that doesn't exist — should not error.
	data := makeTarGz(t, [][2]string{
		{filepath.Join(dir, ".wh.ghost.txt"), ""},
	})
	gr, _ := gzip.NewReader(bytes.NewReader(data))
	defer gr.Close()

	if err := UnpackWhiteout(gr, "/"); err != nil {
		t.Fatalf("whiteout of nonexistent file should not error: %v", err)
	}
}
