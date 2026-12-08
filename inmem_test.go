package bfs_test

import (
	"slices"
	"strconv"
	"testing"

	"github.com/bsm/bfs"
	"github.com/bsm/bfs/testdata/lint"
)

func TestInMem(t *testing.T) {
	bucket := bfs.NewInMem()
	support := lint.Supports{Metadata: true}
	lint.Common(t, bucket, support)
	lint.Slow(t, bucket, support)
}

func TestInMem_Glob_sorted(t *testing.T) {
	ctx := t.Context()
	bucket := bfs.NewInMem()
	for i := range 20 {
		name := "f" + strconv.Itoa(100+i) + ".txt"
		if err := bfs.WriteObject(ctx, bucket, name, nil, nil); err != nil {
			t.Fatal("Unexpected error", err)
		}
	}

	it, err := bucket.Glob(ctx, "*")
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	defer it.Close()

	var names []string
	for it.Next() {
		names = append(names, it.Name())
	}
	if len(names) != 20 || !slices.IsSorted(names) {
		t.Errorf("Expected 20 sorted names, got %v", names)
	}
}
