package cache

import (
	"bytes"
	"compress/gzip"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/require"
	"github.com/tetratelabs/wazero"

	"github.com/yokecd/yoke/internal"
	"github.com/yokecd/yoke/internal/wasi"
)

// testWasm returns a minimal valid wasm module made unique by a custom section name.
func testWasm(name string) []byte {
	wasm := []byte("\x00asm\x01\x00\x00\x00")
	section := append(append([]byte{byte(len(name))}, name...), 0x00) // name + 1 byte payload
	return append(append(wasm, 0x00, byte(len(section))), section...)
}

func gzipped(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	_, err := gw.Write(data)
	require.NoError(t, err)
	require.NoError(t, gw.Close())
	return buf.Bytes()
}

func newCache(t *testing.T, limits Limits) *ModuleCache {
	t.Helper()
	cache := NewModuleCache(t.TempDir(), nil, nil, limits)
	t.Cleanup(cache.Close)
	return cache
}

func instantiate(mod *wasi.Module) error {
	return mod.Instantiate(context.Background(), wazero.NewModuleConfig().WithName(""))
}

// load compiles (or fetches) the module and only hands back a weak pointer, so that the test itself does not keep it alive.
func load(t *testing.T, cache *ModuleCache, name string, attrs ModuleAttrs) weak.Pointer[wasi.Module] {
	t.Helper()
	mod, err := cache.FromSource(t.Context(), testWasm(name), attrs)
	require.NoError(t, err)
	return weak.Make(mod)
}

func pinned(cache *ModuleCache) (mods []*wasi.Module) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	for elem := cache.lru.Front(); elem != nil; elem = elem.Next() {
		mods = append(mods, elem.Value.(*pinNode).mod)
	}
	return mods
}

func entries(cache *ModuleCache) int {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	return len(cache.mods)
}

func TestWeakPool(t *testing.T) {
	cache := newCache(t, Limits{})

	mod, err := cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{})
	require.NoError(t, err)

	hit, err := cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{})
	require.NoError(t, err)
	require.Same(t, mod, hit, "alive module must be served from the weak pool")
	require.Empty(t, pinned(cache))

	ptr := weak.Make(mod)
	mod, hit = nil, nil

	runtime.GC()
	require.Nil(t, ptr.Value(), "unpinned module must be collectable")
	require.Eventually(t, func() bool { return entries(cache) == 0 }, 5*time.Second, time.Millisecond, "dead entry not cleaned up")

	cache.mu.Lock()
	require.Nil(t, cache.timer, "no timer without TTL")
	cache.mu.Unlock()
}

func TestPinnedModulesSurviveGC(t *testing.T) {
	cache := newCache(t, Limits{MaxEntries: 2})

	ptr := load(t, cache, "a", ModuleAttrs{})

	runtime.GC()
	runtime.GC()

	require.NotNil(t, ptr.Value(), "pinned module was collected")

	mod, err := cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{})
	require.NoError(t, err)
	require.Same(t, ptr.Value(), mod)
	require.NoError(t, instantiate(mod))
}

func TestLRUEvictionDemotesToWeakPool(t *testing.T) {
	cache := newCache(t, Limits{MaxEntries: 2})

	a := load(t, cache, "a", ModuleAttrs{})
	b := load(t, cache, "b", ModuleAttrs{})
	c := load(t, cache, "c", ModuleAttrs{})

	require.Equal(t, []*wasi.Module{c.Value(), b.Value()}, pinned(cache))

	runtime.GC()
	require.Nil(t, a.Value(), "evicted module must be left to the GC")
	require.NotNil(t, b.Value())
	require.NotNil(t, c.Value())

	// An evicted module that is still alive (e.g. held by an in-flight caller) is a hit, and is pinned again.
	strongB := b.Value()
	d := load(t, cache, "d", ModuleAttrs{}) // evicts b
	require.Equal(t, []*wasi.Module{d.Value(), c.Value()}, pinned(cache))

	hit, err := cache.FromSource(t.Context(), testWasm("b"), ModuleAttrs{})
	require.NoError(t, err)
	require.Same(t, strongB, hit, "weak pool hit must not recompile")
	require.Equal(t, []*wasi.Module{strongB, d.Value()}, pinned(cache), "weak pool hit must be promoted to the front")
	strongB, hit = nil, nil

	runtime.GC()
	require.Nil(t, c.Value(), "c was evicted by the promotion of b")
	require.NotNil(t, b.Value())
	require.NotNil(t, d.Value())
}

func TestTTLLazyExpiry(t *testing.T) {
	cache := newCache(t, Limits{MaxEntries: 4, TTL: time.Minute})

	var clock atomic.Int64
	clock.Store(time.Now().UnixNano())
	cache.now = func() time.Time { return time.Unix(0, clock.Load()) }
	advance := func(d time.Duration) { clock.Add(int64(d)) }

	a := load(t, cache, "a", ModuleAttrs{})
	advance(30 * time.Second)
	b := load(t, cache, "b", ModuleAttrs{})
	advance(31 * time.Second) // a idle for 61s, b for 31s

	require.Len(t, pinned(cache), 2, "nothing expires without activity before the (real time) timer fires")

	load(t, cache, "b", ModuleAttrs{}) // any use expires idle entries
	require.Equal(t, []*wasi.Module{b.Value()}, pinned(cache))

	runtime.GC()
	require.Nil(t, a.Value())
	require.NotNil(t, b.Value())
}

func TestTTLTimerExpiry(t *testing.T) {
	cache := newCache(t, Limits{MaxEntries: 4, TTL: 50 * time.Millisecond})

	a := load(t, cache, "a", ModuleAttrs{})
	require.Len(t, pinned(cache), 1)

	require.Eventually(t, func() bool { return len(pinned(cache)) == 0 }, 5*time.Second, 5*time.Millisecond, "idle module never unpinned")

	runtime.GC()
	require.Nil(t, a.Value())
}

func TestMaxMemoryVariantsCoexist(t *testing.T) {
	cache := newCache(t, Limits{MaxEntries: 4})

	small, err := cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{MaxMemoryMib: 16})
	require.NoError(t, err)
	large, err := cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{MaxMemoryMib: 32})
	require.NoError(t, err)

	require.NotSame(t, small, large)
	require.EqualValues(t, 16, small.MaxMemoryMib())
	require.EqualValues(t, 32, large.MaxMemoryMib())

	for range 2 {
		hit, err := cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{MaxMemoryMib: 16})
		require.NoError(t, err)
		require.Same(t, small, hit)

		hit, err = cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{MaxMemoryMib: 32})
		require.NoError(t, err)
		require.Same(t, large, hit)
	}
	require.Equal(t, 2, entries(cache))
}

func TestConcurrentLoadsCompileOnce(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		time.Sleep(20 * time.Millisecond) // widen the window for concurrent callers
		_, _ = w.Write(testWasm("url"))
	}))
	defer server.Close()

	cache := newCache(t, Limits{MaxEntries: 8})

	run := func(fn func() (*wasi.Module, error)) []*wasi.Module {
		var (
			wg   sync.WaitGroup
			mods = make([]*wasi.Module, 16)
		)
		for i := range mods {
			wg.Go(func() {
				mod, err := fn()
				if err != nil {
					t.Error(err)
				}
				mods[i] = mod
			})
		}
		wg.Wait()
		return mods
	}

	for _, mods := range [][]*wasi.Module{
		run(func() (*wasi.Module, error) {
			return cache.FromSource(context.Background(), testWasm("src"), ModuleAttrs{})
		}),
		run(func() (*wasi.Module, error) {
			return cache.FromURL(context.Background(), FromURLParams{URL: server.URL})
		}),
	} {
		for _, mod := range mods {
			require.Same(t, mods[0], mod, "concurrent callers compiled more than once")
		}
	}
	require.EqualValues(t, 1, requests.Load(), "concurrent callers downloaded more than once")
	require.Equal(t, 2, entries(cache))
}

func TestWaiterHonorsContext(t *testing.T) {
	unblock := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-unblock
		_, _ = w.Write(testWasm("a"))
	}))
	defer server.Close()

	cache := newCache(t, Limits{MaxEntries: 8})

	leader := make(chan error, 1)
	go func() {
		_, err := cache.FromURL(context.Background(), FromURLParams{URL: server.URL})
		leader <- err
	}()

	waitPending(t, cache)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err := cache.FromURL(ctx, FromURLParams{URL: server.URL})
	require.ErrorIs(t, err, context.DeadlineExceeded, "waiter must not block on the leader's compile")

	close(unblock)
	require.NoError(t, <-leader)
}

func TestCanceledLeaderDoesNotFailWaiter(t *testing.T) {
	var (
		unblock = make(chan struct{})
		once    sync.Once
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-unblock:
			_, _ = w.Write(testWasm("a"))
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	defer once.Do(func() { close(unblock) })

	cache := newCache(t, Limits{MaxEntries: 8})

	leaderCtx, cancelLeader := context.WithCancel(t.Context())
	leader := make(chan error, 1)
	go func() {
		_, err := cache.FromURL(leaderCtx, FromURLParams{URL: server.URL})
		leader <- err
	}()

	waitPending(t, cache)

	waiter := make(chan error, 1)
	go func() {
		_, err := cache.FromURL(t.Context(), FromURLParams{URL: server.URL})
		waiter <- err
	}()
	time.Sleep(20 * time.Millisecond) // let the waiter block on the leader

	cancelLeader()
	require.ErrorIs(t, <-leader, context.Canceled)

	once.Do(func() { close(unblock) })
	require.NoError(t, <-waiter, "waiter must retry when the leader's own context is canceled")
}

func waitPending(t *testing.T, cache *ModuleCache) {
	t.Helper()
	require.Eventually(t, func() bool {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		return len(cache.pending) == 1
	}, 5*time.Second, time.Millisecond)
}

func TestFromSourceGzip(t *testing.T) {
	cache := newCache(t, Limits{})

	wasm := testWasm("a")
	mod, err := cache.FromSource(t.Context(), gzipped(t, wasm), ModuleAttrs{})
	require.NoError(t, err)
	require.Equal(t, internal.SHA256HexString(wasm), mod.SHA256Checksum(), "gzipped source must compile the decompressed wasm")
	require.NoError(t, instantiate(mod))

	_, err = cache.FromSource(t.Context(), []byte{0x1f, 0x8b, 0x08, 0x00, 0xde, 0xad}, ModuleAttrs{})
	require.ErrorContains(t, err, "gzip")

	defer func(limit int) { maxWasmSize = limit }(maxWasmSize)
	maxWasmSize = 1 << 10

	_, err = cache.FromSource(t.Context(), gzipped(t, make([]byte, 1<<20)), ModuleAttrs{})
	require.ErrorContains(t, err, "exceeds")
}

func TestFromURLChecksAllowListAndChecksumOnCacheHit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(testWasm("a"))
	}))
	defer server.Close()

	cache := newCache(t, Limits{MaxEntries: 8})
	cache.AllowList = internal.Globs{server.URL}

	sha := internal.SHA256HexString(testWasm("a"))

	mod, err := cache.FromURL(t.Context(), FromURLParams{URL: server.URL})
	require.NoError(t, err)

	hit, err := cache.FromURL(t.Context(), FromURLParams{URL: server.URL, Checksum: strings.ToUpper(sha)})
	require.NoError(t, err)
	require.Same(t, mod, hit)

	_, err = cache.FromURL(t.Context(), FromURLParams{URL: server.URL, Checksum: strings.Repeat("0", 64)})
	require.ErrorContains(t, err, "failed to validate checksum")

	cache.AllowList = internal.Globs{"https://elsewhere/*"}
	_, err = cache.FromURL(t.Context(), FromURLParams{URL: server.URL})
	require.True(t, IsDisallowedModuleError(err), "allow-list must be enforced before cache hits: %v", err)
}

func TestFromURLDiskHitDoesNotRewrite(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = w.Write(testWasm("a"))
	}))
	defer server.Close()

	dir := t.TempDir()

	fetch := func() {
		cache := NewModuleCache(dir, nil, nil)
		_, err := cache.FromURL(t.Context(), FromURLParams{URL: server.URL})
		require.NoError(t, err)
	}

	fetch()
	require.EqualValues(t, 1, requests.Load())

	path := NewModuleCache(dir, nil, nil).fsPath(server.URL)
	before, err := os.Stat(path)
	require.NoError(t, err)

	time.Sleep(20 * time.Millisecond) // ensure a rewrite would produce a different mtime

	fetch() // fresh in-memory cache: must be served from disk
	require.EqualValues(t, 1, requests.Load(), "expected disk hit")

	after, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, before.ModTime(), after.ModTime(), "cache file was rewritten")

	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, file := range files {
		require.NotContains(t, file.Name(), ".tmp-", "leftover temp file")
	}
}

func TestCloseUnpinsAndStopsTimer(t *testing.T) {
	cache := NewModuleCache(t.TempDir(), nil, nil, Limits{MaxEntries: 4, TTL: time.Hour})

	a := load(t, cache, "a", ModuleAttrs{})
	require.Len(t, pinned(cache), 1)

	cache.Close()
	cache.Close() // idempotent

	require.Empty(t, pinned(cache))
	runtime.GC()
	require.Nil(t, a.Value())
}

func TestDroppedCacheDoesNotLeakPinnedModules(t *testing.T) {
	var wc weak.Pointer[ModuleCache]
	var wm weak.Pointer[wasi.Module]

	func() {
		cache := NewModuleCache(t.TempDir(), nil, nil, Limits{MaxEntries: 4})
		wc = weak.Make(cache)
		wm = load(t, cache, "a", ModuleAttrs{})
		require.NotNil(t, wm.Value())
	}()

	require.Eventually(t, func() bool {
		runtime.GC()
		return wc.Value() == nil && wm.Value() == nil
	}, 2*time.Second, 10*time.Millisecond, "dropping cache without Close must not leak cache or pinned modules")
}

func TestDiskCacheCorruptFileRefetches(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = w.Write(testWasm("a"))
	}))
	defer server.Close()

	dir := t.TempDir()
	cache := NewModuleCache(dir, nil, nil, Limits{MaxEntries: 4})
	require.NoError(t, os.WriteFile(cache.fsPath(server.URL), []byte("not-gzip"), 0o600))

	mod, err := cache.FromURL(t.Context(), FromURLParams{URL: server.URL})
	require.NoError(t, err)
	require.NotNil(t, mod)
	require.EqualValues(t, 1, requests.Load())

	// Disk file should now be healed and serve a fresh cache without hitting the network.
	cache2 := NewModuleCache(dir, nil, nil, Limits{MaxEntries: 4})
	mod2, err := cache2.FromURL(t.Context(), FromURLParams{URL: server.URL})
	require.NoError(t, err)
	require.NotNil(t, mod2)
	require.EqualValues(t, 1, requests.Load(), "healed disk cache should avoid network refetch")
}
