package bfsscp_test

import (
	"context"
	"errors"
	"net"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bsm/bfs"
	"github.com/bsm/bfs/bfsscp"
	"github.com/bsm/bfs/testdata/lint"
	"golang.org/x/crypto/ssh"
)

const serverAddr = "127.0.0.1:7022"

func Test(t *testing.T) {
	bucket := newBucket(t)

	t.Run("common", func(t *testing.T) {
		lint.Common(t, bucket, lint.Supports{})
	})
}

func TestConnect(t *testing.T) {
	skipWithoutServer(t)

	bucket, err := bfs.Connect(t.Context(), "scp://root:root@127.0.0.1:7022/~/prefix?tmpdir=test")
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	if err := bucket.Close(); err != nil {
		t.Error("Unexpected error", err)
	}
}

func TestConnect_absoluteAndRelativePaths(t *testing.T) {
	skipWithoutServer(t)
	ctx := t.Context()

	bucket, err := bfs.Connect(ctx, "scp://root:root@127.0.0.1:7022/~/prefix")
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	if err := bfs.WriteObject(ctx, bucket, "test", nil, nil); err != nil {
		t.Fatal("Unexpected error", err)
	}
	if _, err := bucket.Head(ctx, "test"); err != nil {
		t.Fatal("Unexpected error", err)
	}
	if err := bucket.Close(); err != nil {
		t.Fatal("Unexpected error", err)
	}

	bucket, err = bfs.Connect(ctx, "scp://root:root@127.0.0.1:7022/prefix")
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	defer bucket.Close()

	if _, err := bucket.Head(ctx, "test"); err != bfs.ErrNotFound {
		t.Errorf("Expected %v, got %v", bfs.ErrNotFound, err)
	}
}

func TestBucket_Glob_relativeToPrefix(t *testing.T) {
	bucket := newBucket(t)
	ctx := t.Context()

	for _, name := range []string{"top.txt", "logs/a.log", "cfg/x.json"} {
		if err := bfs.WriteObject(ctx, bucket, name, nil, nil); err != nil {
			t.Fatal("Unexpected error", err)
		}
	}

	tests := []struct {
		pattern string
		exp     []string
	}{
		{"**/*.log", []string{"logs/a.log"}},
		{"{top,cfg/x}.*", []string{"cfg/x.json", "top.txt"}},
		{"*/*", []string{"cfg/x.json", "logs/a.log"}},
	}
	for _, tc := range tests {
		if got := glob(t, bucket, tc.pattern); !reflect.DeepEqual(tc.exp, got) {
			t.Errorf("Glob(%q): expected %v, got %v", tc.pattern, tc.exp, got)
		}
	}

	for _, name := range glob(t, bucket, "logs/**") {
		if err := bucket.Remove(ctx, name); err != nil {
			t.Fatal("Unexpected error", err)
		}
	}
	if exp, got := []string{"cfg/x.json", "top.txt"}, glob(t, bucket, "**"); !reflect.DeepEqual(exp, got) {
		t.Errorf("Expected %v, got %v", exp, got)
	}
}

func TestBucket_Head_directory(t *testing.T) {
	bucket := newBucket(t)
	ctx := t.Context()

	if err := bfs.WriteObject(ctx, bucket, "dir/a.txt", nil, nil); err != nil {
		t.Fatal("Unexpected error", err)
	}
	if _, err := bucket.Head(ctx, "dir"); err != bfs.ErrNotFound {
		t.Errorf("Expected %v, got %v", bfs.ErrNotFound, err)
	}
}

func TestNew_nilConfig(t *testing.T) {
	// Must not panic, whether the server runs or not.
	if b, err := bfsscp.New(serverAddr, nil); err == nil {
		_ = b.Close()
	}
}

func TestNew_hostKeyCallback(t *testing.T) {
	skipWithoutServer(t)

	_, err := bfsscp.New(serverAddr, &bfsscp.Config{
		Username: "root",
		Password: "root",
		HostKeyCallback: func(string, net.Addr, ssh.PublicKey) error {
			return errors.New("unknown host")
		},
	})
	if err == nil || !strings.Contains(err.Error(), "unknown host") {
		t.Errorf("Expected an unknown host error, got %v", err)
	}
}

// newBucket returns a bucket with a unique prefix, which is removed when the
// test ends.
func newBucket(t *testing.T) bfs.Bucket {
	t.Helper()
	skipWithoutServer(t)

	prefix := "x/" + strconv.FormatInt(time.Now().UnixNano(), 10)
	bucket, err := bfsscp.New(serverAddr, &bfsscp.Config{Prefix: prefix, Username: "root", Password: "root"})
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

// skipWithoutServer skips the test if the SSH server is not running.
func skipWithoutServer(t *testing.T) {
	t.Helper()

	b, err := bfsscp.New(serverAddr, &bfsscp.Config{Username: "root", Password: "root"})
	if err != nil {
		t.Skip("skipping test, no sandbox access:", err)
	}
	defer b.Close()

	if _, err := b.Head(t.Context(), "____"); err != bfs.ErrNotFound {
		t.Skip("skipping test, no sandbox access:", err)
	}
}

func glob(t *testing.T, bucket bfs.Bucket, pattern string) []string {
	t.Helper()

	it, err := bucket.Glob(t.Context(), pattern)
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
	slices.Sort(names)
	return names
}
