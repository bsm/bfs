package bfs_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/bsm/bfs"
)

func TestWriteObject(t *testing.T) {
	ctx := t.Context()
	bucket := bfs.NewInMem()

	if err := bfs.WriteObject(ctx, bucket, "path/to/file", []byte("testdata"), nil); err != nil {
		t.Fatal("Unexpected error", err)
	}

	exp := map[string]int64{"path/to/file": 8}
	if got := bucket.ObjectSizes(); !reflect.DeepEqual(exp, got) {
		t.Errorf("Expected %#v, got %#v", exp, got)
	}
}

func TestCopyObject(t *testing.T) {
	ctx := t.Context()
	bucket := bfs.NewInMem()

	if err := bfs.WriteObject(ctx, bucket, "src.txt", []byte("testdata"), nil); err != nil {
		t.Fatal("Unexpected error", err)
	}
	if err := bfs.CopyObject(ctx, bucket, "src.txt", "dst.txt", nil); err != nil {
		t.Fatal("Unexpected error", err)
	}

	exp := map[string]int64{"src.txt": 8, "dst.txt": 8}
	if got := bucket.ObjectSizes(); !reflect.DeepEqual(exp, got) {
		t.Errorf("Expected %#v, got %#v", exp, got)
	}
}

func TestCopyObject_withOptions(t *testing.T) {
	ctx := t.Context()
	bucket := &strictBucket{InMem: bfs.NewInMem()}

	if err := bfs.WriteObject(ctx, bucket, "src.txt", []byte("testdata"), nil); err != nil {
		t.Fatal("Unexpected error", err)
	}
	opts := &bfs.WriteOptions{ContentType: "text/plain"}
	if err := bfs.CopyObject(ctx, bucket, "src.txt", "dst.txt", opts); err != nil {
		t.Fatal("Unexpected error", err)
	}

	info, err := bucket.Head(ctx, "dst.txt")
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	if exp, got := "text/plain", info.ContentType; exp != got {
		t.Errorf("Expected %q, got %q", exp, got)
	}
}

// strictBucket has a native Copy that drops options, and fails a Commit
// while a reader is still open, as FTP does.
type strictBucket struct {
	*bfs.InMem
	readerOpen bool
}

func (*strictBucket) Copy(context.Context, string, string) error {
	return errors.New("native copy ignores options")
}

func (b *strictBucket) Open(ctx context.Context, name string) (bfs.Reader, error) {
	r, err := b.InMem.Open(ctx, name)
	if err != nil {
		return nil, err
	}
	b.readerOpen = true
	return &strictReader{Reader: r, bucket: b}, nil
}

func (b *strictBucket) Create(ctx context.Context, name string, opts *bfs.WriteOptions) (bfs.Writer, error) {
	w, err := b.InMem.Create(ctx, name, opts)
	if err != nil {
		return nil, err
	}
	return &strictWriter{Writer: w, bucket: b}, nil
}

type strictReader struct {
	bfs.Reader
	bucket *strictBucket
}

func (r *strictReader) Close() error {
	r.bucket.readerOpen = false
	return r.Reader.Close()
}

type strictWriter struct {
	bfs.Writer
	bucket *strictBucket
}

func (w *strictWriter) Commit() error {
	if w.bucket.readerOpen {
		return errors.New("commit with an open reader")
	}
	return w.Writer.Commit()
}

func TestRemoveAll(t *testing.T) {
	ctx := t.Context()
	bucket := bfs.NewInMem()

	if err := bfs.WriteObject(ctx, bucket, "a/b.txt", []byte("testdata"), nil); err != nil {
		t.Fatal("Unexpected error", err)
	}
	if err := bfs.WriteObject(ctx, bucket, "a/b/c.txt", []byte("testdata"), nil); err != nil {
		t.Fatal("Unexpected error", err)
	}
	if err := bfs.WriteObject(ctx, bucket, "d.txt", []byte("testdata"), nil); err != nil {
		t.Fatal("Unexpected error", err)
	}
	if err := bfs.WriteObject(ctx, bucket, "e/f.txt", []byte("testdata"), nil); err != nil {
		t.Fatal("Unexpected error", err)
	}
	if got := bucket.ObjectSizes(); len(got) != 4 {
		t.Errorf("Expected %d items, got %#v", 4, got)
	}

	if err := bfs.RemoveAll(ctx, bucket, "a/**"); err != nil {
		t.Fatal("Unexpected error", err)
	}
	exp := map[string]int64{"d.txt": 8, "e/f.txt": 8}
	if got := bucket.ObjectSizes(); !reflect.DeepEqual(exp, got) {
		t.Errorf("Expected %#v, got %#v", exp, got)
	}

	if err := bfs.RemoveAll(ctx, bucket, "**"); err != nil {
		t.Fatal("Unexpected error", err)
	}
	if got := bucket.ObjectSizes(); len(got) != 0 {
		t.Errorf("Expected %d items, got %#v", 0, got)
	}
}
