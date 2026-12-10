package cmp

import (
	"archive/tar"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"google.golang.org/grpc"
)

const (
	maxWasmSize      = 64 << 20
	maxInputFileSize = 16 << 20
)

// chunkReader exposes the File chunks of an AppStreamRequest stream as an io.Reader.
type chunkReader struct {
	stream grpc.ServerStream
	buf    []byte
}

func (r *chunkReader) Read(p []byte) (int, error) {
	for len(r.buf) == 0 {
		var req appStreamRequest
		if err := r.stream.RecvMsg(&req); err != nil {
			return 0, err // io.EOF once repo-server half-closes.
		}
		if req.File == nil {
			return 0, errors.New("unexpected metadata message in file stream")
		}
		r.buf = req.File.Chunk
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

// WriteTo hands whole chunks to w, avoiding an intermediate copy (io.Copy prefers it).
func (r *chunkReader) WriteTo(w io.Writer) (total int64, err error) {
	if len(r.buf) > 0 {
		n, err := w.Write(r.buf)
		total, r.buf = int64(n), nil
		if err != nil {
			return total, err
		}
	}
	for {
		var req appStreamRequest
		if err := r.stream.RecvMsg(&req); err != nil {
			if err == io.EOF {
				return total, nil
			}
			return total, err
		}
		if req.File == nil {
			return total, errors.New("unexpected metadata message in file stream")
		}
		n, err := w.Write(req.File.Chunk)
		total += int64(n)
		if err != nil {
			return total, err
		}
	}
}

// repoStream is the tgz stream of the repository following the metadata message.
// Every byte read is hashed so the checksum can be checked once the stream is drained.
type repoStream struct {
	io.Reader
	chunks *chunkReader
	hash   hash.Hash
}

func newRepoStream(stream grpc.ServerStream) *repoStream {
	chunks, h := &chunkReader{stream: stream}, sha256.New()
	return &repoStream{Reader: io.TeeReader(chunks, h), chunks: chunks, hash: h}
}

// drain consumes the rest of the stream. It must run before any streaming RPC returns:
// repo-server only reads the response after sending everything, so an early return
// stalls it on HTTP/2 flow control (or makes it fail with EOF).
func (r *repoStream) drain() error {
	// Equivalent to io.Copy(io.Discard, r.Reader) but hashes whole chunks without copying them.
	_, err := r.chunks.WriteTo(r.hash)
	return err
}

func (r *repoStream) verify(checksum string) error {
	if checksum == "" {
		return nil
	}
	if actual := hex.EncodeToString(r.hash.Sum(nil)); actual != checksum {
		return fmt.Errorf("repository stream checksum mismatch: expected %q but got %q", checksum, actual)
	}
	return nil
}

// repoPath resolves name (relative to the app directory) to a path relative to the repository root.
// It rejects anything escaping the repository root.
func repoPath(appRelPath, name string) (string, error) {
	if path.IsAbs(name) || !filepath.IsLocal(path.Clean(appRelPath)) {
		return "", fmt.Errorf("illegal path %q: must be relative to the application directory", name)
	}
	result := path.Join(appRelPath, name)
	if !filepath.IsLocal(result) {
		return "", fmt.Errorf("illegal path %q: escapes the repository", name)
	}
	return result, nil
}

// tarName normalizes a tar header name the same way ArgoCD's untar does.
func tarName(name string) string {
	return strings.TrimPrefix(path.Clean(name), "/")
}

// scanFiles reads the wanted files (repository-relative path -> size limit) out of a tgz stream into memory
// without touching disk. It stops reading as soon as all files are found; the caller drains the rest.
func scanFiles(r io.Reader, wanted map[string]int64) (map[string][]byte, error) {
	gz, err := gzip.NewReader(r)
	if err != nil {
		return nil, fmt.Errorf("failed to read repository gzip stream: %w", err)
	}
	tr := tar.NewReader(gz)

	files := make(map[string][]byte, len(wanted))
	for len(files) < len(wanted) {
		header, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("failed to read repository tar stream: %w", err)
		}
		if header.Typeflag != tar.TypeReg {
			continue
		}
		name := tarName(header.Name)
		limit, ok := wanted[name]
		if !ok {
			continue
		}
		if header.Size > limit {
			return nil, fmt.Errorf("file %q exceeds the %d MiB limit", name, limit>>20)
		}
		data, err := io.ReadAll(io.LimitReader(tr, limit))
		if err != nil {
			return nil, fmt.Errorf("failed to read %q from repository stream: %w", name, err)
		}
		files[name] = data
	}
	return files, nil
}

// untar extracts a tgz stream into dst. All writes go through os.Root so entries cannot escape dst.
// ponytail: symlinks are skipped; add them (with target validation) if build-mode apps need them.
func untar(r io.Reader, dst string) error {
	root, err := os.OpenRoot(dst)
	if err != nil {
		return err
	}
	defer root.Close()

	gz, err := gzip.NewReader(r)
	if err != nil {
		return fmt.Errorf("failed to read repository gzip stream: %w", err)
	}
	tr := tar.NewReader(gz)

	for {
		header, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("failed to read repository tar stream: %w", err)
		}

		name := tarName(header.Name)
		if name == "." || name == "" {
			continue
		}

		switch header.Typeflag {
		case tar.TypeDir:
			if err := root.MkdirAll(name, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := root.MkdirAll(path.Dir(name), 0o755); err != nil {
				return err
			}
			f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
			if err != nil {
				return err
			}
			_, err = io.Copy(f, tr)
			if closeErr := f.Close(); err == nil {
				err = closeErr
			}
			if err != nil {
				return fmt.Errorf("failed to write %q: %w", name, err)
			}
		}
	}
}
