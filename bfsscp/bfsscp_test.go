package bfsscp_test

import (
	"context"
	"errors"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/bsm/bfs"
	"github.com/bsm/bfs/bfsscp"
	"github.com/bsm/bfs/testdata/lint"
	. "github.com/bsm/ginkgo/v2"
	. "github.com/bsm/gomega"
	"golang.org/x/crypto/ssh"
)

const (
	serverAddr = "127.0.0.1:7022"
)

var _ = Describe("Bucket", func() {
	var opts lint.Options
	var ctx = context.Background()

	BeforeEach(func() {
		prefix := "x/" + strconv.FormatInt(time.Now().UnixNano(), 10)
		subject, err := bfsscp.New(serverAddr, &bfsscp.Config{Prefix: prefix, Username: "root", Password: "root"})
		Expect(err).NotTo(HaveOccurred())

		opts = lint.Options{
			Subject: subject,
		}
	})

	It("should register scp scheme", func() {
		subject, err := bfs.Connect(ctx, "scp://root:root@127.0.0.1:7022/~/prefix?tmpdir=test")
		Expect(err).NotTo(HaveOccurred())
		Expect(subject.Close()).To(Succeed())
	})

	It("should allow for absolute and relative paths", func() {
		subject, err := bfs.Connect(ctx, "scp://root:root@127.0.0.1:7022/~/prefix")
		Expect(err).NotTo(HaveOccurred())

		file, err := subject.Create(ctx, "test", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(file.Commit()).To(Succeed())

		info, err := subject.Head(ctx, "test")
		Expect(err).NotTo(HaveOccurred())
		Expect(info).NotTo(BeNil())

		Expect(subject.Close()).To(Succeed())

		subject, err = bfs.Connect(ctx, "scp://root:root@127.0.0.1:7022/prefix")
		Expect(err).NotTo(HaveOccurred())

		info, err = subject.Head(ctx, "test")
		Expect(err).To(Equal(bfs.ErrNotFound))
		Expect(info).To(BeNil())

		Expect(subject.Close()).To(Succeed())
	})

	Context("defaults", lint.Lint(&opts))

	It("should glob names relative to the prefix", func() {
		subject := opts.Subject
		Expect(bfs.WriteObject(ctx, subject, "top.txt", nil, nil)).To(Succeed())
		Expect(bfs.WriteObject(ctx, subject, "logs/a.log", nil, nil)).To(Succeed())
		Expect(bfs.WriteObject(ctx, subject, "cfg/x.json", nil, nil)).To(Succeed())

		Expect(glob(subject, "**/*.log")).To(ConsistOf("logs/a.log"))
		Expect(glob(subject, "{top,cfg/x}.*")).To(ConsistOf("top.txt", "cfg/x.json"))
		Expect(glob(subject, "*/*")).To(ConsistOf("logs/a.log", "cfg/x.json"))

		for _, name := range glob(subject, "logs/**") {
			Expect(subject.Remove(ctx, name)).To(Succeed())
		}
		Expect(glob(subject, "**")).To(ConsistOf("top.txt", "cfg/x.json"))
	})

	It("should not head directories", func() {
		Expect(bfs.WriteObject(ctx, opts.Subject, "dir/a.txt", nil, nil)).To(Succeed())

		_, err := opts.Subject.Head(ctx, "dir")
		Expect(err).To(Equal(bfs.ErrNotFound))
	})

	It("should not panic without a config", func() {
		Expect(func() { _, _ = bfsscp.New(serverAddr, nil) }).NotTo(Panic())
	})

	It("should check host keys", func() {
		_, err := bfsscp.New(serverAddr, &bfsscp.Config{
			Username: "root",
			Password: "root",
			HostKeyCallback: func(string, net.Addr, ssh.PublicKey) error {
				return errors.New("unknown host")
			},
		})
		Expect(err).To(MatchError(ContainSubstring("unknown host")))
	})
})

func glob(b bfs.Bucket, pattern string) []string {
	it, err := b.Glob(context.Background(), pattern)
	Expect(err).NotTo(HaveOccurred())
	defer it.Close()

	var names []string
	for it.Next() {
		names = append(names, it.Name())
	}
	Expect(it.Error()).NotTo(HaveOccurred())
	return names
}

// ------------------------------------------------------------------------

func TestSuite(t *testing.T) {
	if err := sandboxCheck(); err != nil {
		t.Skipf("skipping test, no sandbox access: %v", err)
		return
	}

	RegisterFailHandler(Fail)
	RunSpecs(t, "bfs/bfsscp")
}

func sandboxCheck() error {
	ctx := context.Background()
	b, err := bfsscp.New(serverAddr, &bfsscp.Config{Username: "root", Password: "root"})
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
	b, err := bfsscp.New(serverAddr, &bfsscp.Config{Prefix: "x/", Username: "root", Password: "root"})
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
