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
	live    map[string]int // sha256 -> number of unclosed (or compiling) modules sharing that content in the compilation cache
	open    int            // entries created and not yet fully closed (leased ones included)
	closed  bool

	compilationClosed bool

	pending map[cacheKey]chan struct{} // keys being compiled; closed once the compile finished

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
		pending:   map[cacheKey]chan struct{}{},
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
// Modules with outstanding leases stay usable and are closed when their last lease is released;
// the compilation cache is closed once no entry is open and no compile is pending (closing it earlier breaks them in wazero).
func (cache *ModuleCache) Close(ctx context.Context) error {
	cache.mu.Lock()
	cache.closed = true
	var toClose []*entry
	for _, e := range cache.entries {
		if cache.evictLocked(e) {
			toClose = append(toClose, e)
		}
	}
	compilation := cache.compilationToCloseLocked()
	cache.mu.Unlock()

	var errs []error
	for _, e := range toClose {
		errs = append(errs, cache.closeEntry(ctx, e))
	}
	if compilation != nil {
		errs = append(errs, compilation.Close(ctx))
	}
	return xerr.Join(errs...)
}

// compilationToCloseLocked hands back the shared compilation cache exactly once, when the cache is closed
// and nothing can use it any more: every lease is on an open entry, and an entry stays open until closeEntry has
// finished closing it, so open == 0 also means no lease is outstanding and no module is mid-close. cache.mu must be held.
func (cache *ModuleCache) compilationToCloseLocked() wazero.CompilationCache {
	if !cache.closed || cache.open > 0 || len(cache.pending) > 0 || cache.compilation == nil || cache.compilationClosed {
		return nil
	}
	cache.compilationClosed = true
	return cache.compilation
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
	expected := cmp.Or(params.Checksum, internal.ChecksumFromPath(params.URL))

	mod, release, err := cache.getOrCompile(ctx, key, params.Attrs, func() ([]byte, error) {
		wasm, fromDisk, err := cache.loadWasm(ctx, params.URL, params.Insecure)
		if err != nil {
			return nil, fmt.Errorf("failed to load remote wasm: %w", err)
		}

		if expected != "" {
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
	if err != nil {
		return nil, nil, err
	}

	// The cache key does not include the checksum: a module cached for this URL must still match the one requested.
	if actual := mod.SHA256Checksum(); expected != "" && actual != expected {
		release()
		return nil, nil, fmt.Errorf("failed to validate checksum for module: expected %q but got %q", expected, actual)
	}

	return mod, release, nil
}

// getOrCompile returns the cached module for key with a lease, compiling it at most once at a time per key.
func (cache *ModuleCache) getOrCompile(ctx context.Context, key cacheKey, attrs ModuleAttrs, load func() ([]byte, error)) (*wasi.Module, func(), error) {
	for {
		cache.mu.Lock()
		if e, ok := cache.entries[key]; ok {
			mod, release := cache.leaseLocked(e)
			cache.mu.Unlock()
			return mod, release, nil
		}
		if cache.closed {
			cache.mu.Unlock()
			return nil, nil, errors.New("module cache is closed")
		}
		if done, ok := cache.pending[key]; ok {
			cache.mu.Unlock()
			select {
			case <-done:
				continue // compiled (or failed): look again, and compile ourselves if it is still missing.
			case <-ctx.Done():
				return nil, nil, context.Cause(ctx)
			}
		}
		done := make(chan struct{})
		cache.pending[key] = done
		cache.mu.Unlock()

		defer func() {
			cache.mu.Lock()
			delete(cache.pending, key)
			compilation := cache.compilationToCloseLocked()
			cache.mu.Unlock()
			close(done)
			if compilation != nil {
				_ = compilation.Close(context.Background())
			}
		}()

		return cache.compile(ctx, key, attrs, load)
	}
}

func (cache *ModuleCache) compile(ctx context.Context, key cacheKey, attrs ModuleAttrs, load func() ([]byte, error)) (*wasi.Module, func(), error) {
	wasm, err := load()
	if err != nil {
		return nil, nil, err
	}

	// Count the module as a user of its compiled code before compiling: compiling may reuse code a sibling
	// with the same wasm is closing, and the count is what keeps that sibling from deleting it (see closeEntry).
	sha := internal.SHA256HexString(wasm)
	if cache.compilation != nil {
		cache.mu.Lock()
		cache.live[sha]++
		cache.mu.Unlock()
	}

	mod, err := wasi.Compile(ctx, wasi.CompileParams{
		Wasm:             wasm,
		CacheDir:         cache.fsRoot,
		CompilationCache: cache.compilation,
		MaxMemoryMib:     attrs.MaxMemoryMib,
		HostFunctionMap:  attrs.HostFunctionMap,
	})
	if err != nil {
		if cache.compilation != nil {
			cache.mu.Lock()
			_ = cache.unshareLocked(ctx, sha, nil)
			cache.mu.Unlock()
		}
		return nil, nil, fmt.Errorf("failed to compile module: %w", err)
	}

	return cache.insert(ctx, key, &mod)
}

// leaseLocked hands out a lease on e. cache.mu must be held.
func (cache *ModuleCache) leaseLocked(e *entry) (*wasi.Module, func()) {
	e.refs++
	e.lastUsed = time.Now()
	cache.lru.MoveToFront(e.elem)
	return e.mod, cache.releaser(e)
}

func (cache *ModuleCache) insert(ctx context.Context, key cacheKey, mod *wasi.Module) (*wasi.Module, func(), error) {
	e := &entry{key: key, mod: mod, refs: 1, lastUsed: time.Now()}

	cache.mu.Lock()
	cache.open++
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
			e.lastUsed = time.Now() // idle time starts when the module was last used, not when it was handed out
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
// The last entry closed after Close closes the shared compilation cache, once nothing of the entry uses it any more.
func (cache *ModuleCache) closeEntry(ctx context.Context, e *entry) error {
	var err error
	if cache.compilation == nil {
		err = e.mod.Close(ctx)
	} else {
		cache.mu.Lock()
		err = cache.unshareLocked(ctx, e.mod.SHA256Checksum(), e.mod.CompiledModule)
		cache.mu.Unlock()
		err = xerr.Join(err, e.mod.Runtime.Close(ctx))
	}

	cache.mu.Lock()
	cache.open--
	compilation := cache.compilationToCloseLocked()
	cache.mu.Unlock()
	if compilation != nil {
		err = xerr.Join(err, compilation.Close(ctx))
	}
	return err
}

// unshareLocked drops one user of the compiled code for sha and deletes it from the shared engine with the last one.
// It runs under cache.mu so that a concurrent compile of the same wasm (counted in compile) either keeps the code
// alive or starts after it is gone, never compiling against code that is deleted under it.
func (cache *ModuleCache) unshareLocked(ctx context.Context, sha string, compiled wazero.CompiledModule) error {
	if cache.live[sha]--; cache.live[sha] > 0 {
		return nil
	}
	delete(cache.live, sha)
	if compiled == nil {
		return nil
	}
	return compiled.Close(ctx)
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

// maxWasmSize bounds decompressed modules so a small gzip bomb cannot exhaust memory. A var for tests.
var maxWasmSize = 512 << 20

func gunzip(data []byte) ([]byte, error) {
	gr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("failed to create gzip reader: %w", err)
	}
	wasm, err := io.ReadAll(io.LimitReader(gr, int64(maxWasmSize)+1))
	if err != nil {
		return nil, fmt.Errorf("failed to gunzip module: %w", err)
	}
	if len(wasm) > maxWasmSize {
		return nil, fmt.Errorf("decompressed module exceeds the %d MiB limit", maxWasmSize>>20)
	}
	return wasm, nil
}
