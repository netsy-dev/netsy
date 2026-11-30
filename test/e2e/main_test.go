// Netsy <https://netsy.dev>
// Copyright The Netsy Authors
// SPDX-License-Identifier: Apache-2.0

package e2e

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// suite holds the state shared by all tests in the package.
var suite struct {
	root      string // temp directory for the whole run
	bin       string // netsy binary under test
	certsDir  string
	endpoint  string // S3 endpoint the tests and proxies talk to
	accessKey string
	secretKey string
	s3        *s3.Client
	bucket    string // shared bucket; each cluster uses its own key prefix
}

func TestMain(m *testing.M) {
	os.Exit(runMain(m))
}

// runMain sets up the shared certs and object storage, runs the tests,
// then tears everything down.
func runMain(m *testing.M) (code int) {
	if os.Getenv("NETSY_E2E") != "1" {
		fmt.Println("skipping e2e tests: run make e2e, or set NETSY_E2E=1")
		return 0
	}

	root, err := os.MkdirTemp("", "netsy-e2e-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "e2e: %v\n", err)
		return 1
	}
	suite.root = root
	ran := false
	defer func() {
		if ran && (code != 0 || os.Getenv("NETSY_E2E_KEEP") == "1") {
			fmt.Printf("e2e: logs and data kept in %s\n", root)
			return
		}
		_ = os.RemoveAll(root)
	}()

	// Certs and object storage each take a few seconds; set them up together.
	start := time.Now()
	setupErr := make(chan error, 1)
	go func() { setupErr <- setupSuite() }()
	stopS3, s3Err := startObjectStorage()
	if stopS3 != nil {
		defer stopS3()
	}
	if err := <-setupErr; err != nil {
		fmt.Fprintf(os.Stderr, "e2e: setup failed: %v\n", err)
		return 1
	}
	if s3Err != nil {
		fmt.Fprintf(os.Stderr, "e2e: object storage: %v\n", s3Err)
		return 1
	}
	if err := createBucket(); err != nil {
		fmt.Fprintf(os.Stderr, "e2e: %v\n", err)
		return 1
	}
	fmt.Printf("e2e: certs and object storage (%s, bucket %s) ready in %s\n", suite.endpoint, suite.bucket, time.Since(start).Round(time.Millisecond))

	ran = true
	return m.Run()
}

// setupSuite finds the netsy binary and generates the cluster certs with
// the same script make start uses.
func setupSuite() error {
	repoRoot, err := filepath.Abs("../..")
	if err != nil {
		return err
	}

	suite.bin = os.Getenv("NETSY_E2E_BIN")
	if suite.bin == "" {
		suite.bin = filepath.Join(repoRoot, "bin", "netsy")
	}
	if _, err := os.Stat(suite.bin); err != nil {
		return fmt.Errorf("netsy binary %s not found, run make build: %w", suite.bin, err)
	}

	suite.certsDir = filepath.Join(suite.root, "certs")
	cmd := exec.Command(filepath.Join(repoRoot, "scripts", "dev", "certs.sh"), "3")
	cmd.Env = append(os.Environ(), "NETSY_CERTS_DIR="+suite.certsDir)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("certs.sh: %w\n%s", err, out)
	}
	return nil
}

// startObjectStorage starts SeaweedFS on free loopback ports, or uses
// NETSY_E2E_S3_ENDPOINT, and returns a function that stops it.
func startObjectStorage() (stop func(), err error) {
	suite.accessKey, suite.secretKey = "test", "test"
	if endpoint := os.Getenv("NETSY_E2E_S3_ENDPOINT"); endpoint != "" {
		suite.endpoint = endpoint
		if v := os.Getenv("AWS_ACCESS_KEY_ID"); v != "" {
			suite.accessKey, suite.secretKey = v, os.Getenv("AWS_SECRET_ACCESS_KEY")
		}
		suite.s3 = newS3Client(endpoint)
		return func() {}, waitS3Ready(30 * time.Second)
	}

	weed := os.Getenv("NETSY_E2E_WEED")
	if weed == "" {
		if weed, err = exec.LookPath("weed"); err != nil {
			return nil, errors.New("SeaweedFS (weed) not found on PATH; install it or set NETSY_E2E_WEED or NETSY_E2E_S3_ENDPOINT")
		}
	}
	if out, err := exec.Command(weed, "version").CombinedOutput(); err != nil {
		return nil, fmt.Errorf("%s version failed (set NETSY_E2E_WEED to a working binary): %w\n%s", weed, err, out)
	}

	ports, err := freePorts(8)
	if err != nil {
		return nil, err
	}
	master, masterGRPC, volume, volumeGRPC, filer, filerGRPC, s3Port, s3GRPC := ports[0], ports[1], ports[2], ports[3], ports[4], ports[5], ports[6], ports[7]

	dir := filepath.Join(suite.root, "seaweedfs")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	identities := `{"identities":[{"name":"test","credentials":[{"accessKey":"test","secretKey":"test"}],"actions":["Admin","Read","List","Tagging","Write"]}]}`
	if err := os.WriteFile(filepath.Join(dir, "s3.json"), []byte(identities), 0o600); err != nil {
		return nil, err
	}
	logFile, err := os.Create(filepath.Join(dir, "weed.log"))
	if err != nil {
		return nil, err
	}

	p := strconv.Itoa
	cmd := exec.Command(weed, "server", "-dir="+dir, "-ip=127.0.0.1", "-ip.bind=127.0.0.1",
		"-master.port="+p(master), "-master.port.grpc="+p(masterGRPC), "-master.volumeSizeLimitMB=64",
		"-volume.port="+p(volume), "-volume.port.grpc="+p(volumeGRPC), "-volume.max=50",
		"-filer", "-filer.port="+p(filer), "-filer.port.grpc="+p(filerGRPC),
		"-s3", "-s3.port="+p(s3Port), "-s3.port.grpc="+p(s3GRPC), "-s3.config="+filepath.Join(dir, "s3.json"),
		"-s3.port.iceberg=0", "-s3.port.lance=0", "-s3.iam=false",
	)
	// Netsy always requests SSE-S3, which SeaweedFS only accepts with a KEK.
	cmd.Env = append(os.Environ(), "WEED_S3_SSE_KEK="+randomHex(32))
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start weed: %w", err)
	}

	stop = func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			_ = cmd.Process.Kill()
			<-done
		}
		_ = logFile.Close()
		// SeaweedFS also listens on unix sockets named after its ports.
		for _, name := range []string{
			"master-grpc-" + p(masterGRPC), "volume-grpc-" + p(volumeGRPC),
			"filer-" + p(filer), "filer-grpc-" + p(filerGRPC),
			"s3-" + p(s3Port), "s3-grpc-" + p(s3GRPC),
		} {
			_ = os.Remove(filepath.Join(os.TempDir(), "seaweedfs-"+name+".sock"))
			_ = os.Remove("/tmp/seaweedfs-" + name + ".sock")
		}
	}

	suite.endpoint = fmt.Sprintf("http://127.0.0.1:%d", s3Port)
	suite.s3 = newS3Client(suite.endpoint)
	if err := waitS3Ready(60 * time.Second); err != nil {
		stop()
		return nil, fmt.Errorf("%w (see %s)", err, logFile.Name())
	}
	return stop, nil
}

// createBucket creates the shared bucket, or reuses it if it exists. All
// clusters share one bucket, each under its own key prefix, so the suite
// needs a single bucket on any endpoint.
func createBucket() error {
	suite.bucket = os.Getenv("NETSY_E2E_S3_BUCKET")
	if suite.bucket == "" {
		suite.bucket = "netsy-e2e"
	}
	_, err := suite.s3.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(suite.bucket)})
	var owned *types.BucketAlreadyOwnedByYou
	if err != nil && !errors.As(err, &owned) {
		return fmt.Errorf("create bucket %s: %w", suite.bucket, err)
	}
	return nil
}

// newS3Client returns a path-style S3 client for endpoint with the suite's
// static credentials.
func newS3Client(endpoint string) *s3.Client {
	return s3.New(s3.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(endpoint),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(suite.accessKey, suite.secretKey, ""),
	})
}

// waitS3Ready polls ListBuckets until the endpoint answers.
func waitS3Ready(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := suite.s3.ListBuckets(ctx, &s3.ListBucketsInput{})
		cancel()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("S3 endpoint %s not ready after %s: %w", suite.endpoint, timeout, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

var (
	portsMu   sync.Mutex
	portsUsed = map[int]bool{}
)

// freePorts returns n free loopback TCP ports, never handing out the same
// port twice in one run, so parallel tests cannot collide.
func freePorts(n int) (ports []int, err error) {
	portsMu.Lock()
	defer portsMu.Unlock()
	listeners := make([]net.Listener, 0, n)
	defer func() {
		for _, l := range listeners {
			_ = l.Close()
		}
	}()
	for len(ports) < n {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		listeners = append(listeners, l)
		port := l.Addr().(*net.TCPAddr).Port
		if portsUsed[port] {
			continue
		}
		portsUsed[port] = true
		ports = append(ports, port)
	}
	return ports, nil
}

// randomHex returns n random bytes, hex encoded.
func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
