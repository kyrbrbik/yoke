package cmp

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/yokecd/yoke/internal/wasi/cache"
	"github.com/yokecd/yoke/internal/wasi/host"
)

type tarEntry struct {
	Name     string
	Body     []byte
	Typeflag byte
	Linkname string
}

func makeTgz(t testing.TB, entries ...tarEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, e := range entries {
		header := &tar.Header{Name: e.Name, Mode: 0o644, Size: int64(len(e.Body)), Typeflag: e.Typeflag, Linkname: e.Linkname}
		if header.Typeflag == 0 {
			header.Typeflag = tar.TypeReg
		}
		if header.Typeflag != tar.TypeReg {
			header.Size = 0
		}
		require.NoError(t, tw.WriteHeader(header))
		if header.Typeflag == tar.TypeReg {
			_, err := tw.Write(e.Body)
			require.NoError(t, err)
		}
	}
	require.NoError(t, tw.Close())
	require.NoError(t, gz.Close())
	return buf.Bytes()
}

func checksum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// padding returns n bytes of incompressible data to push streams well past the 128 KiB HTTP/2 window.
func padding(n int) []byte {
	data := make([]byte, n)
	_, _ = rand.NewChaCha8([32]byte{}).Read(data)
	return data
}

func params(t testing.TB, ps ...map[string]any) string {
	t.Helper()
	data, err := json.Marshal(ps)
	require.NoError(t, err)
	return string(data)
}

func appEnv(parameters string) []envEntry {
	return []envEntry{
		{Name: "ARGOCD_APP_NAME", Value: "test"},
		{Name: "ARGOCD_APP_NAMESPACE", Value: "foo"},
		{Name: "ARGOCD_APP_PARAMETERS", Value: parameters},
	}
}

// startServer serves svc on a fresh unix socket and returns a connected client.
func startServer(t testing.TB, svc *service) *grpc.ClientConn {
	t.Helper()

	if svc == nil {
		svc = &service{}
	}
	if svc.mods == nil {
		mods, err := cache.NewModuleCache(t.TempDir(), nil, nil, cache.Limits{MaxEntries: 8})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, mods.Close(context.Background())) })
		svc.mods = mods
	}
	if svc.hostFuncs == nil {
		svc.hostFuncs = host.BuildFunctionMap(svc.client)
	}
	if svc.logger == nil {
		svc.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if svc.namespace == "" {
		svc.namespace = "argocd"
	}

	// unix socket paths are limited to ~108 bytes, so avoid t.TempDir's long names.
	dir, err := os.MkdirTemp("", "cmp")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "yokecd.sock")

	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)

	server := newGRPCServer(svc)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	conn, err := grpc.NewClient(
		"unix://"+socket,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodecV2(codec{})),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

// call performs a client-streaming RPC the way repo-server does: metadata, all chunks, then CloseAndRecv.
// Like repo-server (util/cmp/stream.go sendFile), a failed send is returned as-is, hiding the server's status.
func call(ctx context.Context, conn *grpc.ClientConn, method string, md *manifestRequestMetadata, repo []byte, chunkSize int, resp message) error {
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true}, "/"+serviceName+"/"+method)
	if err != nil {
		return err
	}
	if err := stream.SendMsg(&appStreamRequest{Metadata: md}); err != nil {
		return fmt.Errorf("error sending metadata: %w", err)
	}
	for len(repo) > 0 {
		n := min(chunkSize, len(repo))
		if err := stream.SendMsg(&appStreamRequest{File: &file{Chunk: repo[:n]}}); err != nil {
			return fmt.Errorf("error sending file: %w", err)
		}
		repo = repo[n:]
	}
	if err := stream.CloseSend(); err != nil {
		return err
	}
	return stream.RecvMsg(resp)
}

func generate(t testing.TB, conn *grpc.ClientConn, md *manifestRequestMetadata, repo []byte, chunkSize int) (*manifestResponse, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var resp manifestResponse
	return &resp, call(ctx, conn, "GenerateManifest", md, repo, chunkSize, &resp)
}

func TestRepoPath(t *testing.T) {
	for _, tc := range []struct {
		App, Name, Expected, Error string
	}{
		{App: ".", Name: "values.yaml", Expected: "values.yaml"},
		{App: "apps/demo", Name: "values.yaml", Expected: "apps/demo/values.yaml"},
		{App: "apps/demo", Name: "./sub/../values.yaml", Expected: "apps/demo/values.yaml"},
		{App: "apps/demo", Name: "../shared/values.yaml", Expected: "apps/shared/values.yaml"},
		{App: "apps/demo", Name: "../../../etc/passwd", Error: "escapes the repository"},
		{App: ".", Name: "../x", Error: "escapes the repository"},
		{App: "apps", Name: "/etc/passwd", Error: "must be relative"},
		{App: "../outside", Name: "values.yaml", Error: "must be relative"},
	} {
		actual, err := repoPath(tc.App, tc.Name)
		if tc.Error != "" {
			require.ErrorContains(t, err, tc.Error, "%s + %s", tc.App, tc.Name)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, tc.Expected, actual)
	}
}

func TestScanFiles(t *testing.T) {
	repo := makeTgz(t,
		tarEntry{Name: "apps/", Typeflag: tar.TypeDir},
		tarEntry{Name: "apps/demo/other.yaml", Body: []byte("other")},
		tarEntry{Name: "./apps/demo/values.yaml", Body: []byte("foo: bar")},
		tarEntry{Name: "apps/demo/link.yaml", Typeflag: tar.TypeSymlink, Linkname: "/etc/passwd"},
		tarEntry{Name: "../apps/demo/escape.yaml", Body: []byte("evil")},
		tarEntry{Name: "apps/demo/big.bin", Body: padding(2048)},
		tarEntry{Name: "zzz/after.yaml", Body: []byte("never read")},
	)

	files, err := scanFiles(bytes.NewReader(repo), map[string]int64{
		"apps/demo/values.yaml": 1024,
		"apps/demo/link.yaml":   1024,
	})
	require.NoError(t, err)
	require.Equal(t, map[string][]byte{"apps/demo/values.yaml": []byte("foo: bar")}, files, "symlinks and unrelated files are ignored")

	// "../apps/demo/escape.yaml" stays outside the root after cleaning, so it can never match a wanted path.
	files, err = scanFiles(bytes.NewReader(repo), map[string]int64{"apps/demo/escape.yaml": 1024})
	require.NoError(t, err)
	require.Empty(t, files)

	_, err = scanFiles(bytes.NewReader(repo), map[string]int64{"apps/demo/big.bin": 1024})
	require.ErrorContains(t, err, "exceeds")
}

func TestUntarStaysInRoot(t *testing.T) {
	parent := t.TempDir()
	dst := filepath.Join(parent, "repo")
	require.NoError(t, os.Mkdir(dst, 0o755))

	repo := makeTgz(t,
		tarEntry{Name: "apps/demo/main.go", Body: []byte("package main")},
		tarEntry{Name: "apps/demo/link", Typeflag: tar.TypeSymlink, Linkname: "../../../../etc"},
	)
	require.NoError(t, untar(bytes.NewReader(repo), dst))

	data, err := os.ReadFile(filepath.Join(dst, "apps/demo/main.go"))
	require.NoError(t, err)
	require.Equal(t, "package main", string(data))

	_, err = os.Lstat(filepath.Join(dst, "apps/demo/link"))
	require.ErrorIs(t, err, os.ErrNotExist, "symlinks are not extracted")

	for _, name := range []string{"../escape.txt", "a/../../escape.txt"} {
		err := untar(bytes.NewReader(makeTgz(t, tarEntry{Name: name, Body: []byte("evil")})), dst)
		require.ErrorContains(t, err, "escapes", name)
		_, err = os.Stat(filepath.Join(parent, "escape.txt"))
		require.ErrorIs(t, err, os.ErrNotExist, name)
	}
}

func TestGenerateManifestStreamHandling(t *testing.T) {
	conn := startServer(t, nil)

	big := makeTgz(t,
		tarEntry{Name: "apps/demo/values.yaml", Body: []byte("foo: {hello: world}")},
		tarEntry{Name: "apps/demo/blob.bin", Body: padding(4 << 20)},
	)
	require.Greater(t, len(big), 1<<20)

	t.Run("discard mode never gunzips", func(t *testing.T) {
		// Not a gzip stream at all: only a mode that doesn't decompress gets to the (failing) module fetch.
		garbage := padding(1 << 20)
		_, err := generate(t, conn, &manifestRequestMetadata{
			AppRelPath: "apps/demo",
			Checksum:   checksum(garbage),
			Env:        appEnv(params(t, map[string]any{"name": "wasm", "string": "http://127.0.0.1:1/flight.wasm"})),
		}, garbage, 1024)
		require.ErrorContains(t, err, "failed to execute flight wasm")
		require.NotContains(t, err.Error(), "gzip")
	})

	t.Run("early config error past 128KiB still drains", func(t *testing.T) {
		for _, chunkSize := range []int{1024, 256 << 10} {
			_, err := generate(t, conn, &manifestRequestMetadata{
				AppRelPath: "apps/demo",
				Checksum:   checksum(big),
				Env:        appEnv(params(t, map[string]any{"name": "args", "array": []string{"x"}})),
			}, big, chunkSize)
			require.ErrorContains(t, err, "wasm parameter must be provided or build enabled")
		}
	})

	t.Run("missing metadata", func(t *testing.T) {
		_, err := generate(t, conn, &manifestRequestMetadata{AppRelPath: "apps/demo"}, big, 1024)
		require.ErrorContains(t, err, "ARGOCD_APP_NAME")
	})

	t.Run("path traversal in inputFiles", func(t *testing.T) {
		_, err := generate(t, conn, &manifestRequestMetadata{
			AppRelPath: "apps/demo",
			Checksum:   checksum(big),
			Env: appEnv(params(t,
				map[string]any{"name": "wasm", "string": "http://127.0.0.1:1/flight.wasm"},
				map[string]any{"name": "inputFiles", "array": []string{"../../../etc/passwd"}},
			)),
		}, big, 1024)
		require.ErrorContains(t, err, "escapes the repository")
	})

	t.Run("missing input file", func(t *testing.T) {
		_, err := generate(t, conn, &manifestRequestMetadata{
			AppRelPath: "apps/demo",
			Checksum:   checksum(big),
			Env: appEnv(params(t,
				map[string]any{"name": "wasm", "string": "http://127.0.0.1:1/flight.wasm"},
				map[string]any{"name": "inputFiles", "array": []string{"nope.yaml"}},
			)),
		}, big, 1024)
		require.ErrorContains(t, err, "could not read file 'nope.yaml'")
	})

	t.Run("checksum mismatch", func(t *testing.T) {
		_, err := generate(t, conn, &manifestRequestMetadata{
			AppRelPath: "apps/demo",
			Checksum:   strings.Repeat("0", 64),
			Env: appEnv(params(t,
				map[string]any{"name": "wasm", "string": "http://127.0.0.1:1/flight.wasm"},
				map[string]any{"name": "inputFiles", "array": []string{"values.yaml"}},
			)),
		}, big, 1024)
		require.ErrorContains(t, err, "checksum mismatch")
	})

	t.Run("input files are read before the remote fetch", func(t *testing.T) {
		_, err := generate(t, conn, &manifestRequestMetadata{
			AppRelPath: "apps/demo",
			Checksum:   checksum(big),
			Env: appEnv(params(t,
				map[string]any{"name": "wasm", "string": "http://127.0.0.1:1/flight.wasm"},
				map[string]any{"name": "inputFiles", "array": []string{"values.yaml"}},
			)),
		}, big, 1024)
		// Getting as far as the module fetch means the scan, drain and checksum all succeeded.
		require.ErrorContains(t, err, "failed to execute flight wasm")
	})
}
