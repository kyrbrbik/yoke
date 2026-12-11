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
	"syscall"
	"testing"
	"time"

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

func newCache(t *testing.T, limits Limits) *ModuleCache {
	t.Helper()
	cache, err := NewModuleCache(t.TempDir(), nil, nil, limits)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cache.Close(context.Background())) })
	return cache
}

func instantiate(mod *wasi.Module) error {
	return mod.Instantiate(context.Background(), wazero.NewModuleConfig().WithName(""))
}

func count(cache *ModuleCache) (n int) {
	for range cache.All() {
		n++
	}
	return n
}

func TestCacheRetainsModuleAcrossGC(t *testing.T) {
	cache := newCache(t, Limits{MaxEntries: 8})

	first, release, err := cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{})
	require.NoError(t, err)
	release()

	runtime.GC()
	runtime.GC()

	second, release, err := cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{})
	require.NoError(t, err)
	defer release()

	require.Same(t, first, second, "module was recompiled after GC")
	require.NoError(t, instantiate(second))
}

func TestLRUEvictionWaitsForActiveLeases(t *testing.T) {
	cache := newCache(t, Limits{MaxEntries: 1})

	modA, releaseA, err := cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{})
	require.NoError(t, err)

	// Concurrent readers keep executing module A while it gets evicted.
	var (
		wg       sync.WaitGroup
		stop     atomic.Bool
		failures atomic.Int64
	)
	for range 4 {
		wg.Go(func() {
			for !stop.Load() {
				if err := instantiate(modA); err != nil {
					failures.Add(1)
				}
			}
		})
	}

	// Inserting B evicts A from the LRU while leases on A are still held.
	modB, releaseB, err := cache.FromSource(t.Context(), testWasm("b"), ModuleAttrs{})
	require.NoError(t, err)
	defer releaseB()

	require.Equal(t, 1, count(cache))
	for mod := range cache.All() {
		require.Same(t, modB, mod)
	}

	time.Sleep(50 * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	require.Zero(t, failures.Load(), "evicted module was closed while in use")
	require.NoError(t, instantiate(modA), "evicted module must stay usable until released")

	releaseA()
	releaseA() // idempotent

	require.Error(t, instantiate(modA), "evicted module must be closed once its last lease is released")
	require.NoError(t, instantiate(modB))
}

func TestSharedContentSurvivesSiblingEviction(t *testing.T) {
	// Same wasm with different memory limits shares compiled code in the compilation cache.
	// Use an in-memory compilation cache: a dir-backed one would mask the bug by reloading from disk.
	cache, err := NewModuleCache("", nil, nil, Limits{MaxEntries: 1})
	require.NoError(t, err)
	cache.compilation = wazero.NewCompilationCache()
	defer func() { require.NoError(t, cache.Close(context.Background())) }()

	modSmall, release, err := cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{MaxMemoryMib: 16})
	require.NoError(t, err)
	defer release()

	modLarge, releaseLarge, err := cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{MaxMemoryMib: 32})
	require.NoError(t, err)
	require.NotSame(t, modSmall, modLarge)

	// Evict and close modLarge by inserting another module.
	releaseLarge()
	_, releaseOther, err := cache.FromSource(t.Context(), testWasm("b"), ModuleAttrs{})
	require.NoError(t, err)
	releaseOther()

	require.Error(t, instantiate(modLarge))
	require.NoError(t, instantiate(modSmall), "closing a sibling must not delete shared compiled code")
}

func TestTTLExpiry(t *testing.T) {
	cache := newCache(t, Limits{TTL: 50 * time.Millisecond})

	mod, release, err := cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{})
	require.NoError(t, err)

	// A held lease prevents expiry.
	time.Sleep(150 * time.Millisecond)
	require.Equal(t, 1, count(cache))
	require.NoError(t, instantiate(mod))

	release()
	require.Eventually(t, func() bool { return count(cache) == 0 }, 2*time.Second, 10*time.Millisecond)
	require.Error(t, instantiate(mod))
}

func TestFromSourceCompilesOnceAndAcceptsGzip(t *testing.T) {
	cache := newCache(t, Limits{MaxEntries: 8})

	wasm := testWasm("a")

	var (
		wg   sync.WaitGroup
		mods = make([]*wasi.Module, 16)
	)
	for i := range mods {
		wg.Go(func() {
			mod, release, err := cache.FromSource(context.Background(), wasm, ModuleAttrs{})
			if err != nil {
				t.Error(err)
				return
			}
			defer release()
			mods[i] = mod
		})
	}
	wg.Wait()

	for _, mod := range mods {
		require.Same(t, mods[0], mod, "concurrent callers compiled more than once")
	}
	require.Equal(t, 1, count(cache))

	var compressed bytes.Buffer
	gw := gzip.NewWriter(&compressed)
	_, err := gw.Write(wasm)
	require.NoError(t, err)
	require.NoError(t, gw.Close())

	mod, release, err := cache.FromSource(t.Context(), compressed.Bytes(), ModuleAttrs{})
	require.NoError(t, err)
	defer release()

	require.Equal(t, mods[0].SHA256Checksum(), mod.SHA256Checksum(), "gzipped source must compile the decompressed wasm")
	require.NoError(t, instantiate(mod))
}

func TestFromURLDiskHitDoesNotRewrite(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = w.Write(testWasm("a"))
	}))
	defer server.Close()

	dir := t.TempDir()

	load := func() {
		cache, err := NewModuleCache(dir, nil, nil, Limits{MaxEntries: 8})
		require.NoError(t, err)
		defer func() { require.NoError(t, cache.Close(context.Background())) }()

		_, release, err := cache.FromURL(t.Context(), FromURLParams{URL: server.URL})
		require.NoError(t, err)
		release()
	}

	load()
	require.EqualValues(t, 1, requests.Load())

	path := (&ModuleCache{fsRoot: dir}).fsPath(server.URL)
	before, err := os.Stat(path)
	require.NoError(t, err)

	time.Sleep(20 * time.Millisecond) // ensure a rewrite would produce a different mtime

	load() // fresh in-memory cache: must be served from disk
	require.EqualValues(t, 1, requests.Load(), "expected disk hit")

	after, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, before.ModTime(), after.ModTime(), "cache file was rewritten")
	require.Equal(t, before.Sys().(*syscall.Stat_t).Ino, after.Sys().(*syscall.Stat_t).Ino, "cache file was replaced")

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, entry := range entries {
		require.NotContains(t, entry.Name(), ".tmp-", "leftover temp file")
	}
}

func TestCloseWithOutstandingLease(t *testing.T) {
	cache, err := NewModuleCache(t.TempDir(), nil, nil, Limits{})
	require.NoError(t, err)

	mod, release, err := cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{})
	require.NoError(t, err)

	require.NoError(t, cache.Close(t.Context()))
	require.Equal(t, 0, count(cache))

	// Still leased: the module, and the shared compilation cache behind it, must keep working.
	require.NoError(t, instantiate(mod))
	require.False(t, cache.compilationClosed)

	release()
	require.True(t, cache.compilationClosed, "compilation cache closes with the last lease")
	require.Error(t, instantiate(mod))
}

func TestFromURLChecksumCheckedOnCacheHit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(testWasm("a"))
	}))
	defer server.Close()

	cache := newCache(t, Limits{MaxEntries: 8})

	_, release, err := cache.FromURL(t.Context(), FromURLParams{URL: server.URL})
	require.NoError(t, err)
	release()

	_, _, err = cache.FromURL(t.Context(), FromURLParams{URL: server.URL, Checksum: strings.Repeat("0", 64)})
	require.ErrorContains(t, err, "failed to validate checksum")

	_, release, err = cache.FromURL(t.Context(), FromURLParams{URL: server.URL, Checksum: internal.SHA256HexString(testWasm("a"))})
	require.NoError(t, err)
	release()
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
		_, release, err := cache.FromURL(context.Background(), FromURLParams{URL: server.URL})
		if err == nil {
			release()
		}
		leader <- err
	}()

	require.Eventually(t, func() bool {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		return len(cache.pending) == 1
	}, 5*time.Second, time.Millisecond)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, _, err := cache.FromURL(ctx, FromURLParams{URL: server.URL})
	require.ErrorIs(t, err, context.DeadlineExceeded, "waiter must not block on the leader's compile")

	close(unblock)
	require.NoError(t, <-leader)
}

func TestFromSourceRejectsGzipBomb(t *testing.T) {
	defer func(limit int) { maxWasmSize = limit }(maxWasmSize)
	maxWasmSize = 1 << 10

	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	_, _ = gw.Write(make([]byte, 1<<20))
	require.NoError(t, gw.Close())

	_, _, err := newCache(t, Limits{}).FromSource(t.Context(), buf.Bytes(), ModuleAttrs{})
	require.ErrorContains(t, err, "exceeds")
}

// TestCloseRacesReleaseAndEviction closes the cache while leases are released, entries are evicted (LRU and TTL)
// and compiles are in flight. The compilation cache must close exactly when the last entry has finished closing.
func TestCloseRacesReleaseAndEviction(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(testWasm(r.URL.Path))
	}))
	defer server.Close()

	for i := range 20 {
		cache, err := NewModuleCache(t.TempDir(), nil, nil, Limits{MaxEntries: 2, TTL: time.Millisecond})
		require.NoError(t, err)

		var wg sync.WaitGroup
		for g := range 8 {
			wg.Go(func() {
				for n := range 20 {
					var (
						release func()
						err     error
					)
					if n%2 == 0 {
						_, release, err = cache.FromSource(context.Background(), testWasm(string(rune('a'+(g+n)%5))), ModuleAttrs{MaxMemoryMib: uint32(n % 3)})
					} else {
						_, release, err = cache.FromURL(context.Background(), FromURLParams{URL: server.URL + "/" + string(rune('a'+n%5))})
					}
					if err != nil {
						continue // closed
					}
					release()
				}
			})
		}
		time.Sleep(time.Duration(i%5) * time.Millisecond)
		require.NoError(t, cache.Close(context.Background()))
		wg.Wait()

		require.Eventually(t, func() bool {
			cache.mu.Lock()
			defer cache.mu.Unlock()
			return cache.compilationClosed
		}, 5*time.Second, time.Millisecond, "compilation cache never closed")

		cache.mu.Lock()
		require.Zero(t, cache.open)
		require.Empty(t, cache.pending)
		require.Empty(t, cache.live)
		cache.mu.Unlock()
	}
}

func TestCompilationClosesAfterLastEntry(t *testing.T) {
	cache, err := NewModuleCache(t.TempDir(), nil, nil, Limits{})
	require.NoError(t, err)

	_, releaseA, err := cache.FromSource(t.Context(), testWasm("a"), ModuleAttrs{})
	require.NoError(t, err)
	_, releaseB, err := cache.FromSource(t.Context(), testWasm("b"), ModuleAttrs{})
	require.NoError(t, err)
	releaseB() // idle: closed by Close itself

	require.NoError(t, cache.Close(t.Context()))
	require.False(t, cache.compilationClosed, "an entry is still open")

	releaseA()
	require.True(t, cache.compilationClosed)
	require.Zero(t, cache.open)
}
