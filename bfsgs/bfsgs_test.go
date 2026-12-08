package bfsgs_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/bsm/bfs/bfsgs"
	"github.com/bsm/bfs/testdata/lint"
	"google.golang.org/api/option"
)

const bucketName = "bsm-bfs-unittest"

func Test(t *testing.T) {
	skipWithoutBucket(t)

	prefix := "x/" + strconv.FormatInt(time.Now().UnixNano(), 10)
	bucket, err := bfsgs.New(t.Context(), bucketName, &bfsgs.Config{Prefix: prefix})
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	defer bucket.Close()

	supports := lint.Supports{ContentType: true, Metadata: true}
	t.Run("common", func(t *testing.T) {
		lint.Common(t, bucket, supports)
	})
	t.Run("slow", func(t *testing.T) {
		lint.Slow(t, bucket, supports)
	})
}

func TestBucket_Copy_predefinedACL(t *testing.T) {
	var acl string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		acl = r.URL.Query().Get("destinationPredefinedAcl")
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	b, err := bfsgs.New(t.Context(), "bucket", &bfsgs.Config{
		PredefinedACL: "publicRead",
		Options:       []option.ClientOption{option.WithEndpoint(srv.URL), option.WithoutAuthentication()},
	})
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	defer b.Close()

	copier := b.(interface {
		Copy(context.Context, string, string) error
	})
	if err := copier.Copy(t.Context(), "src.txt", "dst.txt"); err == nil {
		t.Fatal("Expected an error")
	}
	if exp := "publicRead"; acl != exp {
		t.Errorf("Expected %q, got %q", exp, acl)
	}
}

// skipWithoutBucket skips the test without access to the test bucket.
func skipWithoutBucket(t *testing.T) {
	t.Helper()

	b, err := bfsgs.New(t.Context(), bucketName, nil)
	if err != nil {
		t.Skip("skipping test, no sandbox access:", err)
	}
	defer b.Close()

	// Head returns ErrNotFound for a missing bucket too, a listing does not.
	it, err := b.Glob(t.Context(), "____")
	if err == nil {
		it.Next()
		err = it.Error()
		_ = it.Close()
	}
	if err != nil {
		t.Skip("skipping test, no sandbox access:", err)
	}
}
