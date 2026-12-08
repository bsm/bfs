package bfss3_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/bsm/bfs"
	"github.com/bsm/bfs/bfss3"
	"github.com/bsm/bfs/testdata/lint"
)

func Test(t *testing.T) {
	cfg, err := config.LoadDefaultConfig(t.Context(),
		config.WithBaseEndpoint("http://127.0.0.1:4566"),
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.StaticCredentialsProvider{
			Value: aws.Credentials{
				AccessKeyID:     "test",
				SecretAccessKey: "test",
			},
		}))
	if err != nil {
		t.Fatal("Unexpected error", err)
	}

	bucket, err := bfss3.New(t.Context(), "bfs-s3-test", &bfss3.Config{AWS: &cfg})
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	defer bucket.Close()

	t.Run("common", func(t *testing.T) {
		lint.Common(t, bucket, lint.Supports{ContentType: true, Metadata: true})
	})

	t.Run("slow", func(t *testing.T) {
		lint.Slow(t, bucket, lint.Supports{ContentType: true, Metadata: true})
	})
}

// fakeS3 answers every request with status 500, or with a truncated
// listing for ListObjectsV2, and records the requests.
type fakeS3 struct {
	mu   sync.Mutex
	reqs []*http.Request
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.reqs = append(f.reqs, r)
	f.mu.Unlock()

	if r.URL.Query().Get("list-type") == "2" {
		_, _ = fmt.Fprint(w, `<ListBucketResult><IsTruncated>true</IsTruncated>`+
			`<NextContinuationToken>next</NextContinuationToken>`+
			`<Contents><Key>a.txt</Key></Contents></ListBucketResult>`)
		return
	}
	w.WriteHeader(http.StatusInternalServerError)
}

func (f *fakeS3) connect(t *testing.T, query string) bfs.Bucket {
	t.Helper()

	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)

	bucket, err := bfs.Connect(t.Context(), "s3://bfs-test?use_path_style=true&region=us-east-1"+
		"&aws_access_key_id=test&aws_secret_access_key=test&endpoint="+srv.URL+query)
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	t.Cleanup(func() { _ = bucket.Close() })
	return bucket
}

func TestBucket_maxRetries(t *testing.T) {
	f := new(fakeS3)
	bucket := f.connect(t, "&max_retries=1")

	if _, err := bucket.Head(t.Context(), "a.txt"); err == nil {
		t.Fatal("Expected an error")
	}
	if exp, got := 2, len(f.reqs); exp != got {
		t.Errorf("Expected %d requests, got %d", exp, got)
	}
}

func TestBucket_Copy_escapesSource(t *testing.T) {
	f := new(fakeS3)
	bucket := f.connect(t, "&max_retries=0")

	if err := bfs.CopyObject(t.Context(), bucket, "a b+c?.txt", "dst.txt", nil); err == nil {
		t.Fatal("Expected an error")
	}
	exp := "bfs-test/a%20b%2Bc%3F.txt"
	if got := f.reqs[0].Header.Get("X-Amz-Copy-Source"); exp != got {
		t.Errorf("Expected %q, got %q", exp, got)
	}
}

func TestIterator_Close(t *testing.T) {
	f := new(fakeS3)
	bucket := f.connect(t, "")

	it, err := bucket.Glob(t.Context(), "*")
	if err != nil {
		t.Fatal("Unexpected error", err)
	}
	if !it.Next() {
		t.Fatal("Expected a first entry", it.Error())
	}
	if err := it.Close(); err != nil {
		t.Fatal("Unexpected error", err)
	}
	if it.Next() {
		t.Error("Expected no entries after Close")
	}
	if exp, got := 1, len(f.reqs); exp != got {
		t.Errorf("Expected %d requests, got %d", exp, got)
	}
}
