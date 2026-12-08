package bfsfs_test

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/bsm/bfs"
	"github.com/bsm/bfs/bfsfs"
	"github.com/bsm/bfs/testdata/lint"
)

func Test(t *testing.T) {
	dir, err := os.MkdirTemp("", "bfsfs")
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	defer os.RemoveAll(dir)

	bucket, err := bfsfs.New(dir, "")
	if err != nil {
		t.Fatal("Unexpected error", err)
	}

	support := lint.Supports{}
	lint.Common(t, bucket, support)
	lint.Slow(t, bucket, support)
}

func TestNew_createsRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "missing", "root")

	bucket, err := bfsfs.New(root, "")
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	defer bucket.Close()

	if _, err := os.Stat(root); err != nil {
		t.Error("Expected root to exist", err)
	}
}

func TestBucket_leadingSlash(t *testing.T) {
	ctx := t.Context()
	bucket, err := bfsfs.New(t.TempDir(), "")
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	defer bucket.Close()

	if err := bfs.WriteObject(ctx, bucket, "/out/a.txt", []byte("data"), nil); err != nil {
		t.Fatal("Unexpected error", err)
	}
	if _, err := bucket.Head(ctx, "/out/a.txt"); err != nil {
		t.Error("Unexpected error", err)
	}
	if _, err := bucket.Head(ctx, "/../missing"); !errors.Is(err, bfs.ErrNotFound) {
		t.Errorf("Expected %v, got %v", bfs.ErrNotFound, err)
	}
}

func TestBucket_Glob_symlinks(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	bucket, err := bfsfs.New(root, "")
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	defer bucket.Close()

	if err := bfs.WriteObject(ctx, bucket, "data/2026/a.txt", []byte("data"), nil); err != nil {
		t.Fatal("Unexpected error", err)
	}
	links := map[string]string{
		"data/outside":  t.TempDir(),                         // leaves the root
		"data/dangling": filepath.Join(root, "no-such-file"), // points nowhere
		"data/latest":   filepath.Join(root, "data", "2026"), // a dir
	}
	for name, target := range links {
		if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
			t.Fatal("Unexpected error", err)
		}
	}

	it, err := bucket.Glob(ctx, "**")
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	defer it.Close()

	var names []string
	for it.Next() {
		names = append(names, it.Name())
	}
	if err := it.Error(); err != nil {
		t.Fatal("Unexpected error", err)
	}
	if exp := []string{"data/2026/a.txt"}; !reflect.DeepEqual(exp, names) {
		t.Errorf("Expected %v, got %v", exp, names)
	}
}

func TestBucket_Close(t *testing.T) {
	bucket, err := bfsfs.New(t.TempDir(), "")
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	if err := bucket.Close(); err != nil {
		t.Fatal("Unexpected error", err)
	}
	if _, err := bucket.Head(t.Context(), "a.txt"); err == nil || errors.Is(err, bfs.ErrNotFound) {
		t.Errorf("Expected a closed-root error, got %v", err)
	}
}
