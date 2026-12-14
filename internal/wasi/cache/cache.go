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
	"runtime"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/yokecd/yoke/internal"
	"github.com/yokecd/yoke/internal/wasi"
	"github.com/yokecd/yoke/internal/xcrypto"
	"github.com/yokecd/yoke/pkg/yoke"
)

// Limits configures how many compiled modules the cache keeps strongly referenced.
// Modules that are not pinned stay reachable through a weak pointer until the garbage collector reclaims them.
type Limits struct {
	// MaxEntries is the maximum number of modules strongly pinned in the LRU list.
	// Values <= 0 disable strong pinning, falling back to a pure weak.Pointer pool.
	MaxEntries int
	// TTL, if positive, unpins an entry from the strong LRU list after it has been
	// idle for at least TTL, demoting it back to the weak.Pointer pool.
	TTL time.Duration
}

type moduleKey struct {
	sha1         string
	maxMemoryMib uint32
}

// urlKey identifies an in-flight FromURL load so concurrent requests for the same URL download it once.
type urlKey struct {
	url          string
	maxMemoryMib uint32
}

type modEntry struct {
	key      moduleKey
	weak     weak.Pointer[wasi.Module]
	pin      *list.Element // non-nil iff pinned in the LRU list
	lastUsed time.Time
}

type pinNode struct {
	entry *modEntry
	mod   *wasi.Module
}

type pendingCompile struct {
	done chan struct{}
	mod  *wasi.Module
	err  error
}

type ModuleCache struct {
	mu      sync.Mutex
	mods    map[moduleKey]*modEntry
	paths   map[string]string // URL -> sha1 of its verified wasm; never pruned, bounded by the allowed URLs in use
	lru     *list.List        // of *pinNode, front is most recently used
	pending map[any]*pendingCompile
	timer   *time.Timer
	limits  Limits
	now     func() time.Time

	fsRoot    string
	AllowList internal.Globs
	Keys      xcrypto.PublicKeySet
}

// NewModuleCache creates a module cache. Without limits it is a pure weak.Pointer pool.
func NewModuleCache(fsRoot string, globs internal.Globs, keys xcrypto.PublicKeySet, limits ...Limits) *ModuleCache {
	cache := &ModuleCache{
		mods:      map[moduleKey]*modEntry{},
		paths:     map[string]string{},
		lru:       list.New(),
		pending:   map[any]*pendingCompile{},
		now:       time.Now,
		fsRoot:    fsRoot,
		AllowList: globs,
		Keys:      keys,
	}
	if len(limits) > 0 {
		cache.limits = limits[0]
	}
	return cache
}

type ModuleAttrs struct {
	MaxMemoryMib    uint32
	HostFunctionMap map[string]any
}

// All returns a snapshot of the modules currently alive in the cache.
func (cache *ModuleCache) All() iter.Seq[*wasi.Module] {
	cache.mu.Lock()
	mods := make([]*wasi.Module, 0, len(cache.mods))
	for _, entry := range cache.mods {
		if mod := entry.weak.Value(); mod != nil {
			mods = append(mods, mod)
		}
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

// Close stops the TTL timer and unpins every module, leaving them to the garbage collector once unused.
// It is safe to call multiple times, or never. The cache stays usable afterwards.
func (cache *ModuleCache) Close() {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	for cache.lru.Len() > 0 {
		cache.unpinLocked(cache.lru.Back())
	}
	if cache.timer != nil {
		cache.timer.Stop()
	}
}

func (cache *ModuleCache) FromSource(ctx context.Context, wasm []byte, attrs ModuleAttrs) (*wasi.Module, error) {
	// Keyed by the source as given so that hits never pay for decompression.
	key := moduleKey{sha1: internal.SHA1HexString(wasm), maxMemoryMib: attrs.MaxMemoryMib}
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
		if data, err := gunzip(compressed); err == nil {
			return data, true, nil
		}
		// Corrupt cached file on disk: fall through to re-fetch and atomically replace it.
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

func (cache *ModuleCache) FromURL(ctx context.Context, params FromURLParams) (*wasi.Module, error) {
	if err := cache.ValidateURL(params.URL); err != nil {
		return nil, err
	}

	expected := cmp.Or(params.Checksum, internal.ChecksumFromPath(params.URL))
	memory := params.Attrs.MaxMemoryMib

	lookup := func() *wasi.Module {
		sha, ok := cache.paths[params.URL]
		if !ok {
			return nil
		}
		return cache.lookupLocked(moduleKey{sha1: sha, maxMemoryMib: memory})
	}

	mod, err := cache.singleflight(ctx, urlKey{url: params.URL, maxMemoryMib: memory}, lookup, func() (*wasi.Module, error) {
		wasm, fromDisk, err := cache.loadWasm(ctx, params.URL, params.Insecure)
		if err != nil {
			return nil, fmt.Errorf("failed to load remote wasm: %w", err)
		}

		if err := verifyChecksum(expected, internal.SHA256HexString(wasm)); err != nil {
			return nil, err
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

		sha := internal.SHA1HexString(wasm)
		mod, err := cache.getOrCompile(ctx, moduleKey{sha1: sha, maxMemoryMib: memory}, params.Attrs, func() ([]byte, error) {
			return wasm, nil
		})
		if err != nil {
			return nil, err
		}

		cache.mu.Lock()
		cache.paths[params.URL] = sha
		cache.mu.Unlock()

		return mod, nil
	})
	if err != nil {
		return nil, err
	}

	// The cache key does not include the checksum: a module cached for this URL must still match the one requested.
	if err := verifyChecksum(expected, mod.SHA256Checksum()); err != nil {
		return nil, err
	}

	return mod, nil
}

func verifyChecksum(expected, actual string) error {
	if expected != "" && !strings.EqualFold(expected, actual) {
		return fmt.Errorf("failed to validate checksum for module: expected %q but got %q", expected, actual)
	}
	return nil
}

func (cache *ModuleCache) getOrCompile(ctx context.Context, key moduleKey, attrs ModuleAttrs, load func() ([]byte, error)) (*wasi.Module, error) {
	lookup := func() *wasi.Module { return cache.lookupLocked(key) }

	return cache.singleflight(ctx, key, lookup, func() (*wasi.Module, error) {
		wasm, err := load()
		if err != nil {
			return nil, err
		}

		instance, err := wasi.Compile(ctx, wasi.CompileParams{
			Wasm:            wasm,
			CacheDir:        cache.fsRoot,
			MaxMemoryMib:    attrs.MaxMemoryMib,
			HostFunctionMap: attrs.HostFunctionMap,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to compile module: %w", err)
		}

		mod := &instance

		cache.mu.Lock()
		cache.insertLocked(key, mod)
		cache.mu.Unlock()

		return mod, nil
	})
}

// singleflight returns lookup() if it finds a module, and otherwise runs fn at most once at a time per key.
// Waiters honor their own ctx. When the leader fails, waiters retry themselves: the failure may be specific
// to the leader (its context was canceled, or it requested a different checksum).
func (cache *ModuleCache) singleflight(ctx context.Context, key any, lookup func() *wasi.Module, fn func() (*wasi.Module, error)) (*wasi.Module, error) {
	for {
		cache.mu.Lock()
		if mod := lookup(); mod != nil {
			cache.mu.Unlock()
			return mod, nil
		}
		if p, ok := cache.pending[key]; ok {
			cache.mu.Unlock()
			select {
			case <-p.done:
				if p.err == nil {
					return p.mod, nil
				}
				continue
			case <-ctx.Done():
				return nil, context.Cause(ctx)
			}
		}
		p := &pendingCompile{done: make(chan struct{})}
		cache.pending[key] = p
		cache.mu.Unlock()

		func() {
			defer func() {
				cache.mu.Lock()
				delete(cache.pending, key)
				cache.mu.Unlock()
				close(p.done)
			}()
			p.err = errors.New("module compilation panicked") // overwritten unless fn panics
			p.mod, p.err = fn()
		}()

		return p.mod, p.err
	}
}

// lookupLocked returns the live module for key, marking it as used. cache.mu must be held.
func (cache *ModuleCache) lookupLocked(key moduleKey) *wasi.Module {
	entry := cache.mods[key]
	if entry == nil {
		return nil
	}
	mod := entry.weak.Value()
	if mod == nil {
		delete(cache.mods, key)
		return nil
	}
	cache.touchLocked(entry, mod)
	return mod
}

// insertLocked adds a freshly compiled module. cache.mu must be held.
func (cache *ModuleCache) insertLocked(key moduleKey, mod *wasi.Module) {
	entry := &modEntry{key: key, weak: weak.Make(mod)}
	cache.mods[key] = entry

	// Drop the map entry once the module is collected. Neither the cleanup nor its arg may reference
	// mod, entry (which reaches mod via entry.pin), or cache strongly.
	self := weak.Make(cache)
	entryWeak := weak.Make(entry)
	runtime.AddCleanup(mod, func(ew weak.Pointer[modEntry]) {
		if cache, entry := self.Value(), ew.Value(); cache != nil && entry != nil {
			cache.dropDead(entry)
		}
	}, entryWeak)

	cache.touchLocked(entry, mod)
}

func (cache *ModuleCache) dropDead(entry *modEntry) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.mods[entry.key] == entry && entry.pin == nil && entry.weak.Value() == nil {
		delete(cache.mods, entry.key)
	}
}

// touchLocked marks entry as most recently used, pinning it when strong pinning is enabled. cache.mu must be held.
func (cache *ModuleCache) touchLocked(entry *modEntry, mod *wasi.Module) {
	entry.lastUsed = cache.now()
	if cache.limits.MaxEntries <= 0 {
		return
	}
	if entry.pin != nil {
		cache.lru.MoveToFront(entry.pin)
	} else {
		entry.pin = cache.lru.PushFront(&pinNode{entry: entry, mod: mod})
		for cache.lru.Len() > cache.limits.MaxEntries {
			cache.unpinLocked(cache.lru.Back())
		}
	}
	cache.expireLocked()
}

// unpinLocked demotes a pinned module to the weak pool. cache.mu must be held.
func (cache *ModuleCache) unpinLocked(elem *list.Element) {
	node := cache.lru.Remove(elem).(*pinNode)
	node.entry.pin = nil
	node.mod = nil
}

// expireLocked unpins idle modules and (re)arms the timer for the next one to go idle. cache.mu must be held.
func (cache *ModuleCache) expireLocked() {
	ttl := cache.limits.TTL
	if ttl <= 0 {
		return
	}
	now := cache.now()
	for elem := cache.lru.Back(); elem != nil; elem = cache.lru.Back() {
		idle := now.Sub(elem.Value.(*pinNode).entry.lastUsed)
		if idle < ttl {
			cache.armTimerLocked(ttl - idle)
			return
		}
		cache.unpinLocked(elem)
	}
	if cache.timer != nil {
		cache.timer.Stop()
	}
}

func (cache *ModuleCache) armTimerLocked(wait time.Duration) {
	if cache.timer != nil {
		cache.timer.Reset(wait)
		return
	}
	// The timer only holds a weak reference so that it never keeps an abandoned cache alive.
	self := weak.Make(cache)
	cache.timer = time.AfterFunc(wait, func() {
		if cache := self.Value(); cache != nil {
			cache.mu.Lock()
			cache.expireLocked()
			cache.mu.Unlock()
		}
	})
}

func (cache *ModuleCache) fsPath(uri string) string {
	return filepath.Join(cache.fsRoot, internal.SHA1HexString([]byte(uri)))
}

// toDisk atomically writes the gzipped wasm to the fs cache so that readers never observe a partial file.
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
