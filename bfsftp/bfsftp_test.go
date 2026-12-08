package bfsftp_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/bsm/bfs"
	"github.com/bsm/bfs/bfsftp"
	"github.com/bsm/bfs/testdata/lint"
	. "github.com/bsm/ginkgo/v2"
	. "github.com/bsm/gomega"
)

const (
	serverAddr = "127.0.0.1:7021"
)

var _ = Describe("Bucket", func() {
	var opts lint.Options

	BeforeEach(func() {
		prefix := "x/" + strconv.FormatInt(time.Now().UnixNano(), 10)
		subject, err := bfsftp.New(serverAddr, &bfsftp.Config{Prefix: prefix, Username: "ftpuser", Password: "ftppass"})
		Expect(err).NotTo(HaveOccurred())

		opts = lint.Options{
			Subject: subject,
		}
	})

	Context("defaults", lint.Lint(&opts))

	It("should head the requested file", func() {
		ctx := context.Background()
		Expect(bfs.WriteObject(ctx, opts.Subject, "a.txt", []byte("a"), nil)).To(Succeed())
		Expect(bfs.WriteObject(ctx, opts.Subject, "b.txt", []byte("bbbbb"), nil)).To(Succeed())

		info, err := opts.Subject.Head(ctx, "b.txt")
		Expect(err).NotTo(HaveOccurred())
		Expect(info.Size).To(Equal(int64(5)))
	})

	It("should buffer writes in tmpdir", func() {
		dir := GinkgoT().TempDir()
		subject, err := bfsftp.New(serverAddr, &bfsftp.Config{TempDir: dir, Username: "ftpuser", Password: "ftppass"})
		Expect(err).NotTo(HaveOccurred())
		defer subject.Close()

		w, err := subject.Create(context.Background(), "x/tmpdir.txt", nil)
		Expect(err).NotTo(HaveOccurred())
		defer w.Discard()

		Expect(w.(interface{ Name() string }).Name()).To(HavePrefix(dir))
	})
})

// ------------------------------------------------------------------------

func TestSuite(t *testing.T) {
	if err := sandboxCheck(); err != nil {
		t.Skipf("skipping test, no sandbox access: %v", err)
		return
	}

	RegisterFailHandler(Fail)
	RunSpecs(t, "bfs/bfsftp")
}

func sandboxCheck() error {
	ctx := context.Background()
	b, err := bfsftp.New(serverAddr, &bfsftp.Config{Username: "ftpuser", Password: "ftppass"})
	if err != nil {
		return err
	}
	defer b.Close()

	if _, err := b.Head(ctx, "____"); err != bfs.ErrNotFound {
		return err
	}
	return nil
}

var _ = AfterSuite(func() {
	ctx := context.Background()
	b, err := bfsftp.New(serverAddr, &bfsftp.Config{Prefix: "x/", Username: "ftpuser", Password: "ftppass"})
	Expect(err).NotTo(HaveOccurred())
	defer b.Close()

	it, err := b.Glob(ctx, "**")
	Expect(err).NotTo(HaveOccurred())
	defer it.Close()

	for it.Next() {
		Expect(b.Remove(ctx, it.Name())).To(Succeed())
	}
	Expect(it.Error()).NotTo(HaveOccurred())
})
