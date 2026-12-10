// Package cmp implements ArgoCD's ConfigManagementPluginService natively, replacing argocd-cmp-server.
// Instead of extracting the whole repository to disk and fork/exec-ing yokecd per application, it reads only
// the files the application needs straight out of the stream and evaluates flights in-process.
package cmp

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/yokecd/yoke/cmd/yokecd/internal/plugin"
	"github.com/yokecd/yoke/cmd/yokecd/internal/svr"
	"github.com/yokecd/yoke/internal/k8s"
	"github.com/yokecd/yoke/internal/wasi/cache"
	"github.com/yokecd/yoke/internal/wasi/host"
)

// deadlineMargin leaves room to return a structured error before repo-server gives up on the call.
const deadlineMargin = 100 * time.Millisecond

type Config struct {
	SocketPath string
	Addr       string
	Namespace  string
	Svr        svr.Config
}

func ConfigFromEnv() Config {
	return Config{
		SocketPath: filepath.Join(cmp.Or(os.Getenv("ARGOCD_PLUGINSOCKFILEPATH"), "/home/argocd/cmp-server/plugins"), "yokecd.sock"),
		Addr:       ":3666",
		Namespace:  cmp.Or(os.Getenv("ARGOCD_NAMESPACE"), "default"),
		Svr:        svr.ConfigFromEnv(),
	}
}

func Run(ctx context.Context, cfg Config) (err error) {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	client, err := svr.NewClient()
	if err != nil {
		return err
	}

	mods, err := cache.NewModuleCache(cfg.Svr.CacheFS, cfg.Svr.ModuleAllowList, cfg.Svr.ModuleVerificationKeys, cfg.Svr.CacheLimits)
	if err != nil {
		return fmt.Errorf("failed to create module cache: %w", err)
	}
	// Close after both servers have shut down so no in-flight execution loses its module.
	defer func() { err = errors.Join(err, mods.Close(context.Background())) }()

	if err := os.Remove(cfg.SocketPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("failed to remove stale socket: %w", err)
	}
	listener, err := net.Listen("unix", cfg.SocketPath)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", cfg.SocketPath, err)
	}
	defer os.Remove(cfg.SocketPath)

	// One limiter for both entrypoints so YOKECD_MAX_CONCURRENCY bounds all evaluations in the process.
	limiter := svr.NewLimiter(cfg.Svr.MaxConcurrency)

	grpcServer := newGRPCServer(&service{
		mods:      mods,
		client:    client,
		hostFuncs: host.BuildFunctionMap(client),
		limiter:   limiter,
		namespace: cfg.Namespace,
		logger:    logger,
	})

	// /health, /memstats and /exec on the same module cache, client and limiter as the plugin service.
	httpServer := &http.Server{Addr: cfg.Addr, Handler: svr.Handler(mods, logger, client, limiter)}

	logger.Info(
		"starting yokecd cmp server",
		"socket", cfg.SocketPath,
		"addr", cfg.Addr,
		"cacheFS", cfg.Svr.CacheFS,
		"cacheMaxModules", cfg.Svr.CacheLimits.MaxEntries,
		"cacheTTL", cfg.Svr.CacheLimits.TTL.String(),
		"maxConcurrency", cfg.Svr.MaxConcurrency,
	)

	errs := make(chan error, 2)
	go func() { errs <- grpcServer.Serve(listener) }()
	go func() {
		if err := httpServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errs <- err
		}
	}()

	select {
	case err = <-errs:
		err = fmt.Errorf("server failed: %w", err)
	case <-ctx.Done():
		logger.Info("shutting down yokecd cmp server")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stopped := make(chan struct{})
	go func() { grpcServer.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-shutdownCtx.Done():
		grpcServer.Stop()
	}

	return errors.Join(err, httpServer.Shutdown(shutdownCtx))
}

func newGRPCServer(svc *service) *grpc.Server {
	server := grpc.NewServer(
		grpc.ForceServerCodecV2(codec{}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second}),
		grpc.MaxRecvMsgSize(100<<20),
	)
	server.RegisterService(&serviceDesc, svc)
	return server
}

type service struct {
	mods      *cache.ModuleCache
	client    *k8s.Client
	hostFuncs map[string]any
	limiter   svr.Limiter
	namespace string
	logger    *slog.Logger
}

var _ pluginService = (*service)(nil)

func (*service) checkPluginConfiguration(*empty) (*checkPluginConfigurationResponse, error) {
	// Discovery is not configured: applications select the plugin by name.
	return &checkPluginConfigurationResponse{}, nil
}

func (*service) getParametersAnnouncement(stream grpc.ServerStream) error {
	var req appStreamRequest
	if err := stream.RecvMsg(&req); err != nil {
		return err
	}
	if err := newRepoStream(stream).drain(); err != nil {
		return err
	}
	return stream.SendMsg(&parametersAnnouncementResponse{})
}

func (s *service) generateManifest(stream grpc.ServerStream) (err error) {
	start := time.Now()

	ctx := stream.Context()
	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-deadlineMargin))
		defer cancel()
	}

	var req appStreamRequest
	if err := stream.RecvMsg(&req); err != nil {
		return err
	}

	repo := newRepoStream(stream)
	// Whatever happens below, consume the rest of the stream before returning (see drain).
	defer func() { _ = repo.drain() }()

	if req.Metadata == nil {
		return status.Error(codes.InvalidArgument, "first message must be the request metadata")
	}
	md := req.Metadata

	defer func() {
		attrs := []any{"app", md.AppName, "path", md.AppRelPath, "duration", time.Since(start).String()}
		if err != nil {
			s.logger.Error("generate manifest", append(attrs, "error", err.Error())...)
			return
		}
		s.logger.Info("generate manifest", attrs...)
	}()

	manifests, err := s.render(ctx, md, repo)
	if err != nil {
		return err
	}

	return stream.SendMsg(&manifestResponse{Manifests: manifests})
}

func (s *service) render(ctx context.Context, md *manifestRequestMetadata, repo *repoStream) ([]string, error) {
	env := map[string]string{"ARGOCD_NAMESPACE": s.namespace}
	for _, e := range md.Env {
		env[e.Name] = e.Value
	}

	// First pass: validate the parameters and learn which inputFiles are actually read.
	var inputFiles []string
	cfg, err := plugin.ConfigFromMap(env, func(name string) ([]byte, error) {
		inputFiles = append(inputFiles, name)
		return []byte("{}"), nil
	})
	if err != nil {
		return nil, err
	}

	wanted := map[string]int64{}
	for _, name := range inputFiles {
		p, err := repoPath(md.AppRelPath, name)
		if err != nil {
			return nil, err
		}
		wanted[p] = maxInputFileSize
	}

	var wasmPath string
	if !cfg.Flight.Build && !plugin.IsRemote(cfg.Flight.Wasm) {
		if wasmPath, err = repoPath(md.AppRelPath, cfg.Flight.Wasm); err != nil {
			return nil, err
		}
		wanted[wasmPath] = maxWasmSize
	}

	var (
		files    map[string][]byte
		buildDir string
	)
	switch {
	case cfg.Flight.Build:
		// Mode 3: go build needs the full source tree on disk.
		if !filepath.IsLocal(filepath.Clean(md.AppRelPath)) {
			return nil, fmt.Errorf("illegal app path %q", md.AppRelPath)
		}
		if buildDir, err = os.MkdirTemp("", "yokecd-build-*"); err != nil {
			return nil, err
		}
		defer os.RemoveAll(buildDir)
		err = untar(repo, buildDir)
	case len(wanted) > 0:
		// Mode 2: pick the needed files out of the stream in memory.
		files, err = scanFiles(repo, wanted)
	default:
		// Mode 1: nothing to read; the stream is only hashed and discarded.
	}
	if err != nil {
		return nil, err
	}

	if err := repo.drain(); err != nil {
		return nil, fmt.Errorf("failed to receive repository stream: %w", err)
	}
	if err := repo.verify(md.Checksum); err != nil {
		return nil, err
	}

	if len(inputFiles) > 0 {
		readFile := func(p string) ([]byte, error) {
			data, ok := files[p]
			if !ok {
				return nil, fs.ErrNotExist
			}
			return data, nil
		}
		if buildDir != "" {
			root, err := os.OpenRoot(buildDir)
			if err != nil {
				return nil, err
			}
			defer root.Close()
			readFile = root.ReadFile
		}

		cfg, err = plugin.ConfigFromMap(env, func(name string) ([]byte, error) {
			p, err := repoPath(md.AppRelPath, name)
			if err != nil {
				return nil, err
			}
			return readFile(p)
		})
		if err != nil {
			return nil, err
		}
	}

	var source []byte
	switch {
	case cfg.Flight.Build:
		wasm, err := plugin.GoBuild(ctx, filepath.Join(buildDir, md.AppRelPath))
		if err != nil {
			return nil, fmt.Errorf("failed to build binary: %w", err)
		}
		defer os.Remove(wasm)
		if source, err = os.ReadFile(wasm); err != nil {
			return nil, err
		}
	case wasmPath != "":
		var ok bool
		if source, ok = files[wasmPath]; !ok {
			return nil, fmt.Errorf("failed to open wasm file %q: %w", cfg.Flight.Wasm, fs.ErrNotExist)
		}
	}

	secrets, err := plugin.LookupSecrets(ctx, s.client, cfg)
	if err != nil {
		return nil, err
	}

	path, err := plugin.WasmPath(cfg.Flight.Wasm, secrets)
	if err != nil {
		return nil, err
	}

	// The stream is fully drained by now: only the evaluation itself holds a slot.
	release, err := s.limiter.Acquire(ctx)
	if err != nil {
		return nil, status.FromContextError(err).Err()
	}
	output, err := svr.Eval(ctx, s.mods, s.client, s.hostFuncs, plugin.ExecuteReq(cfg, path, source))
	release()
	if err != nil {
		return nil, fmt.Errorf("failed to execute flight wasm: %w", err)
	}

	resources, err := plugin.Render(output, cfg)
	if err != nil {
		return nil, err
	}

	manifests := make([]string, len(resources))
	for i, resource := range resources {
		data, err := json.Marshal(resource)
		if err != nil {
			return nil, err
		}
		manifests[i] = string(data)
	}
	return manifests, nil
}
