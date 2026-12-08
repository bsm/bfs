package bfsftp_test

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bsm/bfs"
	"github.com/bsm/bfs/bfsftp"
	"github.com/bsm/bfs/testdata/lint"
)

const serverAddr = "127.0.0.1:7021"

func Test(t *testing.T) {
	bucket := newBucket(t)

	t.Run("common", func(t *testing.T) {
		lint.Common(t, bucket, lint.Supports{})
	})
}

func TestBucket_Head(t *testing.T) {
	bucket := newBucket(t)
	ctx := t.Context()

	if err := bfs.WriteObject(ctx, bucket, "a.txt", []byte("a"), nil); err != nil {
		t.Fatal("Unexpected error", err)
	}
	if err := bfs.WriteObject(ctx, bucket, "b.txt", []byte("bbbbb"), nil); err != nil {
		t.Fatal("Unexpected error", err)
	}

	info, err := bucket.Head(ctx, "b.txt")
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	if exp, got := int64(5), info.Size; exp != got {
		t.Errorf("Expected %d, got %d", exp, got)
	}
}

func TestBucket_Create_tempDir(t *testing.T) {
	skipWithoutServer(t)

	dir := t.TempDir()
	bucket, err := bfsftp.New(serverAddr, &bfsftp.Config{TempDir: dir, Username: "ftpuser", Password: "ftppass"})
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	defer bucket.Close()

	w, err := bucket.Create(t.Context(), "x/tmpdir.txt", nil)
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	defer w.Discard()

	if name := w.(interface{ Name() string }).Name(); !strings.HasPrefix(name, dir) {
		t.Errorf("Expected %q to start with %q", name, dir)
	}
}

// newBucket returns a bucket with a unique prefix, which is removed when the
// test ends.
func newBucket(t *testing.T) bfs.Bucket {
	t.Helper()
	skipWithoutServer(t)

	prefix := "x/" + strconv.FormatInt(time.Now().UnixNano(), 10)
	bucket, err := bfsftp.New(serverAddr, &bfsftp.Config{Prefix: prefix, Username: "ftpuser", Password: "ftppass"})
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	t.Cleanup(func() {
		if err := bfs.RemoveAll(context.Background(), bucket, "**"); err != nil {
			t.Error("Unexpected error", err)
		}
		_ = bucket.Close()
	})
	return bucket
}

// skipWithoutServer skips the test if the FTP server is not running.
func skipWithoutServer(t *testing.T) {
	t.Helper()

	b, err := bfsftp.New(serverAddr, &bfsftp.Config{Username: "ftpuser", Password: "ftppass"})
	if err != nil {
		t.Skip("skipping test, no sandbox access:", err)
	}
	defer b.Close()

	if _, err := b.Head(t.Context(), "____"); err != bfs.ErrNotFound {
		t.Skip("skipping test, no sandbox access:", err)
	}
}
