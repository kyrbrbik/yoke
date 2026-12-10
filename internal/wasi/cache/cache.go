package cache

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/davidmdm/x/xerr"
	"github.com/davidmdm/x/xsync"
	"github.com/tetratelabs/wazero"

	"github.com/yokecd/yoke/internal"
	"github.com/yokecd/yoke/internal/wasi"
	"github.com/yokecd/yoke/internal/xcrypto"
	"github.com/yokecd/yoke/pkg/yoke"
)

// Limits bounds the number of compiled modules held in memory.
type Limits struct {
	// MaxEntries is the maximum number of compiled modules kept in the cache. Zero means unbounded.
	MaxEntries int
	// TTL evicts modules that have not been used for the given duration. Zero disables time based eviction.
	TTL time.Duration
}

type cacheKey struct {
	id           string // URL or sha1 of source
	maxMemoryMib uint32
}

type entry struct {
	key      cacheKey
	mod      *wasi.Module
	refs     int
	evicted  bool
	lastUsed time.Time
	elem     *list.Element
	timer    *time.Timer
}

// ModuleCache holds compiled wasm modules in a strong LRU cache. Modules are handed out as leases:
// every successful FromURL/FromSource call returns a release func that must be called once the caller
// is done with the module. Evicted modules are only closed once all of their leases are released.
type ModuleCache struct {
	mu      sync.Mutex
	entries map[cacheKey]*entry
	lru     *list.List     // front is most recently used
	live    map[string]int // sha256 -> number of unclosed modules sharing that content in the compilation cache
	closed  bool

	locks *xsync.Map[cacheKey, *sync.Mutex]

	limits      Limits
	compilation wazero.CompilationCache

	fsRoot    string
	AllowList internal.Globs
	Keys      xcrypto.PublicKeySet
}

func NewModuleCache(fsRoot string, globs internal.Globs, keys xcrypto.PublicKeySet, limits Limits) (*ModuleCache, error) {
	cache := &ModuleCache{
		entries:   map[cacheKey]*entry{},
		lru:       list.New(),
		live:      map[string]int{},
		locks:     new(xsync.Map[cacheKey, *sync.Mutex]),
		limits:    limits,
		fsRoot:    fsRoot,
		AllowList: globs,
		Keys:      keys,
	}
	if fsRoot != "" {
		compilation, err := wazero.NewCompilationCacheWithDir(fsRoot)
		if err != nil {
			return nil, fmt.Errorf("failed to create compilation cache: %w", err)
		}
		cache.compilation = compilation
	}
	return cache, nil
}

type ModuleAttrs struct {
	MaxMemoryMib    uint32
	HostFunctionMap map[string]any
}

// All returns a snapshot of the modules currently held by the cache.
func (cache *ModuleCache) All() iter.Seq[*wasi.Module] {
	cache.mu.Lock()
	mods := make([]*wasi.Module, 0, cache.lru.Len())
	for elem := cache.lru.Front(); elem != nil; elem = elem.Next() {
		mods = append(mods, elem.Value.(*entry).mod)
	}
	cache.mu.Unlock()

	return func(yield func(*wasi.Module) bool) {
		for _, mod := range mods {
			if !yield(mod) {
				return
			}
		}
	}
}

// Close evicts every module and closes the shared compilation cache.
// Modules with outstanding leases are closed when their last lease is released.
func (cache *ModuleCache) Close(ctx context.Context) error {
	cache.mu.Lock()
	cache.closed = true
	var toClose []*entry
	for _, e := range cache.entries {
		if cache.evictLocked(e) {
			toClose = append(toClose, e)
		}
	}
	cache.mu.Unlock()

	var errs []error
	for _, e := range toClose {
		errs = append(errs, cache.closeEntry(ctx, e))
	}
	if cache.compilation != nil {
		errs = append(errs, cache.compilation.Close(ctx))
	}
	return xerr.Join(errs...)
}

func (cache *ModuleCache) FromSource(ctx context.Context, wasm []byte, attrs ModuleAttrs) (*wasi.Module, func(), error) {
	key := cacheKey{id: internal.SHA1HexString(wasm), maxMemoryMib: attrs.MaxMemoryMib}
	return cache.getOrCompile(ctx, key, attrs, func() ([]byte, error) {
		if !isGzip(wasm) {
			return wasm, nil
		}
		return gunzip(wasm)
	})
}

type ErrDisallowedModule string

func (err ErrDisallowedModule) Error() string {
	return string(err)
}

func (ErrDisallowedModule) Is(err error) bool {
	_, ok := err.(ErrDisallowedModule)
	return ok
}

func IsDisallowedModuleError(err error) bool {
	return errors.Is(err, ErrDisallowedModule(""))
}

func (cache *ModuleCache) loadWasm(ctx context.Context, uri string, insecure bool) (data []byte, fromDisk bool, err error) {
	if compressed, err := os.ReadFile(cache.fsPath(uri)); err == nil {
		data, err := gunzip(compressed)
		if err != nil {
			return nil, false, fmt.Errorf("failed to read cached wasm file: %w", err)
		}
		return data, true, nil
	}

	data, err = yoke.LoadWasmFromURL(ctx, uri, insecure)
	if err != nil {
		return nil, false, fmt.Errorf("failed to load wasm: %w", err)
	}

	return data, false, nil
}

type FromURLParams struct {
	URL      string
	Checksum string
	Insecure bool
	Attrs    ModuleAttrs
}

func (cache *ModuleCache) ValidateURL(url string) error {
	if !cache.AllowList.Match(url) {
		return ErrDisallowedModule(fmt.Sprintf("module %q not allowed", url))
	}
	return nil
}

func (cache *ModuleCache) FromURL(ctx context.Context, params FromURLParams) (*wasi.Module, func(), error) {
	if err := cache.ValidateURL(params.URL); err != nil {
		return nil, nil, err
	}

	key := cacheKey{id: params.URL, maxMemoryMib: params.Attrs.MaxMemoryMib}

	return cache.getOrCompile(ctx, key, params.Attrs, func() ([]byte, error) {
		wasm, fromDisk, err := cache.loadWasm(ctx, params.URL, params.Insecure)
		if err != nil {
			return nil, fmt.Errorf("failed to load remote wasm: %w", err)
		}

		if expected := cmp.Or(params.Checksum, internal.ChecksumFromPath(params.URL)); expected != "" {
			if actual := internal.SHA256HexString(wasm); actual != expected {
				return nil, fmt.Errorf("failed to validate checksum for module: expected %q but got %q", expected, actual)
			}
		}

		if len(cache.Keys) > 0 && (len(cache.AllowList) == 0 || !cache.AllowList.Match(params.URL)) {
			if err := xcrypto.VerifyModule(cache.Keys, wasm); err != nil {
				return nil, fmt.Errorf("failed to verify module: %w", err)
			}
		}

		if !fromDisk {
			if err := cache.toDisk(params.URL, wasm); err != nil {
				return nil, fmt.Errorf("failed to cache module on disk: %w", err)
			}
		}

		return wasm, nil
	})
}

func (cache *ModuleCache) getOrCompile(ctx context.Context, key cacheKey, attrs ModuleAttrs, load func() ([]byte, error)) (*wasi.Module, func(), error) {
	if mod, release := cache.acquire(key); mod != nil {
		return mod, release, nil
	}

	// ponytail: per-key locks are never removed; one small mutex per distinct key ever requested.
	mutex, _ := cache.locks.LoadOrStore(key, new(sync.Mutex))
	mutex.Lock()
	defer mutex.Unlock()

	if mod, release := cache.acquire(key); mod != nil {
		return mod, release, nil
	}

	if cache.isClosed() {
		return nil, nil, errors.New("module cache is closed")
	}

	wasm, err := load()
	if err != nil {
		return nil, nil, err
	}

	mod, err := wasi.Compile(ctx, wasi.CompileParams{
		Wasm:             wasm,
		CacheDir:         cache.fsRoot,
		CompilationCache: cache.compilation,
		MaxMemoryMib:     attrs.MaxMemoryMib,
		HostFunctionMap:  attrs.HostFunctionMap,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("failed to compile module: %w", err)
	}

	return cache.insert(ctx, key, &mod)
}

func (cache *ModuleCache) isClosed() bool {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	return cache.closed
}

// acquire returns the cached module for key with a lease, or nil if absent.
func (cache *ModuleCache) acquire(key cacheKey) (*wasi.Module, func()) {
	cache.mu.Lock()
	defer cache.mu.Unlock()

	e, ok := cache.entries[key]
	if !ok {
		return nil, nil
	}
	e.refs++
	e.lastUsed = time.Now()
	cache.lru.MoveToFront(e.elem)
	return e.mod, cache.releaser(e)
}

func (cache *ModuleCache) insert(ctx context.Context, key cacheKey, mod *wasi.Module) (*wasi.Module, func(), error) {
	e := &entry{key: key, mod: mod, refs: 1, lastUsed: time.Now()}

	cache.mu.Lock()
	cache.live[mod.SHA256Checksum()]++
	if cache.closed {
		// Cache is shutting down: hand out the module but close it as soon as it is released.
		e.evicted = true
		cache.mu.Unlock()
		return mod, cache.releaser(e), nil
	}

	e.elem = cache.lru.PushFront(e)
	cache.entries[key] = e

	var toClose []*entry
	for cache.limits.MaxEntries > 0 && cache.lru.Len() > cache.limits.MaxEntries {
		if victim := cache.lru.Back().Value.(*entry); cache.evictLocked(victim) {
			toClose = append(toClose, victim)
		}
	}
	if ttl := cache.limits.TTL; ttl > 0 {
		e.timer = time.AfterFunc(ttl, func() { cache.expire(e) })
	}
	cache.mu.Unlock()

	for _, victim := range toClose {
		_ = cache.closeEntry(ctx, victim)
	}

	return mod, cache.releaser(e), nil
}

func (cache *ModuleCache) expire(e *entry) {
	cache.mu.Lock()
	if e.evicted {
		cache.mu.Unlock()
		return
	}
	if e.refs > 0 {
		// Still executing: check again later rather than keeping a duplicate compiled alongside it.
		e.timer.Reset(cache.limits.TTL)
		cache.mu.Unlock()
		return
	}
	if remaining := cache.limits.TTL - time.Since(e.lastUsed); remaining > 0 {
		e.timer.Reset(remaining)
		cache.mu.Unlock()
		return
	}
	closeNow := cache.evictLocked(e)
	cache.mu.Unlock()

	if closeNow {
		_ = cache.closeEntry(context.Background(), e)
	}
}

// evictLocked removes e from the cache and reports whether the caller must close it now.
func (cache *ModuleCache) evictLocked(e *entry) bool {
	if e.evicted {
		return false
	}
	e.evicted = true
	delete(cache.entries, e.key)
	cache.lru.Remove(e.elem)
	if e.timer != nil {
		e.timer.Stop()
	}
	return e.refs == 0
}

func (cache *ModuleCache) releaser(e *entry) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			cache.mu.Lock()
			e.refs--
			closeNow := e.evicted && e.refs == 0
			cache.mu.Unlock()
			if closeNow {
				_ = cache.closeEntry(context.Background(), e)
			}
		})
	}
}

// closeEntry closes an evicted module that has no remaining leases.
// Modules compiled from identical wasm share compiled code in the shared compilation cache,
// so the compiled module is only closed once the last module sharing its content is closed.
func (cache *ModuleCache) closeEntry(ctx context.Context, e *entry) error {
	sha := e.mod.SHA256Checksum()

	cache.mu.Lock()
	cache.live[sha]--
	last := cache.live[sha] == 0
	if last {
		delete(cache.live, sha)
	}
	cache.mu.Unlock()

	if last || cache.compilation == nil {
		return e.mod.Close(ctx)
	}
	return e.mod.Runtime.Close(ctx)
}

func (cache *ModuleCache) fsPath(uri string) string {
	return filepath.Join(cache.fsRoot, internal.SHA1HexString([]byte(uri)))
}

// toDisk atomically writes the gzipped wasm to the fs cache so that concurrent readers never observe a partial file.
func (cache *ModuleCache) toDisk(url string, wasm []byte) error {
	var (
		compressed bytes.Buffer
		gw         = gzip.NewWriter(&compressed)
	)
	if _, err := gw.Write(wasm); err != nil {
		return fmt.Errorf("failed to gzip wasm data: %w", err)
	}
	if err := gw.Close(); err != nil {
		return fmt.Errorf("failed to close gzip writer: %w", err)
	}

	dst := cache.fsPath(url)

	tmp, err := os.CreateTemp(filepath.Dir(dst), filepath.Base(dst)+".tmp-*")
	if err != nil {
		return fmt.Errorf("failed to create temp file: %w", err)
	}
	defer os.Remove(tmp.Name()) // no-op after a successful rename

	if _, err := tmp.Write(compressed.Bytes()); err != nil {
		tmp.Close()
		return fmt.Errorf("failed to write gzip wasm to cache: %w", err)
	}
	if err := tmp.Chmod(0o644); err != nil {
		tmp.Close()
		return fmt.Errorf("failed to chmod cache file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("failed to close cache file: %w", err)
	}
	if err := os.Rename(tmp.Name(), dst); err != nil {
		return fmt.Errorf("failed to move cache file into place: %w", err)
	}
	return nil
}

func isGzip(data []byte) bool {
	return len(data) >= 2 && data[0] == 0x1f && data[1] == 0x8b
}

func gunzip(data []byte) ([]byte, error) {
	gr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("failed to create gzip reader: %w", err)
	}
	return io.ReadAll(gr)
}
