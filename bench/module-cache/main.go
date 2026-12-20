package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/yokecd/yoke/internal/wasi"
	"github.com/yokecd/yoke/internal/wasi/cache"
)

type evalRec struct {
	I, Round    int
	Mod         string
	Hit         bool
	GetMs       float64
	ExecMs      float64
	TotalMs     float64
	NumGC       uint32
	AliveBefore int
	HeapAllocMB float64
	RSSMB       float64
}

func procStatus(key string) float64 {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	for s.Scan() {
		if strings.HasPrefix(s.Text(), key+":") {
			fs := strings.Fields(s.Text())
			if len(fs) < 2 {
				return 0
			}
			kb, _ := strconv.ParseFloat(fs[1], 64)
			return kb / 1024
		}
	}
	return 0
}

func mkManifest(mib int) []byte {
	if mib == 0 {
		return nil
	}
	var objs []any
	for i := 0; ; i++ {
		env := make([]any, 0, 20)
		for j := range 20 {
			env = append(env, map[string]any{
				"name":  fmt.Sprintf("ENV_%d_%d", i, j),
				"value": strings.Repeat("v", 40),
			})
		}
		objs = append(objs, map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata": map[string]any{
				"name":        fmt.Sprintf("app-%d", i),
				"namespace":   "default",
				"labels":      map[string]any{"app": fmt.Sprintf("app-%d", i), "team": "x", "tier": "backend"},
				"annotations": map[string]any{"yoke.cd/hash": strings.Repeat("a", 64)},
			},
			"spec": map[string]any{
				"replicas": 3,
				"template": map[string]any{
					"spec": map[string]any{
						"containers": []any{map[string]any{
							"name":      "c",
							"image":     "nginx:1.27",
							"env":       env,
							"resources": map[string]any{"limits": map[string]any{"cpu": "1", "memory": "1Gi"}},
						}},
					},
				},
			},
		})
		if i%50 == 0 {
			b, _ := json.Marshal(objs)
			if len(b) >= mib<<20 {
				return b
			}
		}
	}
}

func pct(xs []float64, p float64) float64 {
	s := slices.Clone(xs)
	slices.Sort(s)
	idx := int(p*float64(len(s)-1) + 0.5)
	return s[idx]
}

func avg(xs []float64) float64 {
	s := 0.0
	for _, x := range xs {
		s += x
	}
	return s / float64(len(xs))
}

func loadMod(ctx context.Context, c *cache.ModuleCache, path string, fromSrc bool) (*wasi.Module, error) {
	if fromSrc {
		wasm, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		return c.FromSource(ctx, wasm, cache.ModuleAttrs{})
	}
	return c.FromURL(ctx, cache.FromURLParams{URL: path})
}

func aliveCount(c *cache.ModuleCache) int {
	n := 0
	for range c.All() {
		n++
	}
	return n
}

func main() {
	var (
		modsFlag = flag.String("mods", "", "comma-separated paths to compiled .wasm flight modules")
		rounds   = flag.Int("rounds", 10, "number of rounds over the module list")
		fsRoot   = flag.String("cachefs", "", "CacheFS directory (empty disables disk compilation cache)")
		churnMiB = flag.Int("churn", 3, "synthetic manifest size in MiB unmarshaled/re-marshaled per eval")
		lruCap   = flag.Int("lru", 8, "ModuleCache LRU capacity (0 = weak.Pointer pool only)")
		fromSrc  = flag.Bool("src", false, "load modules via FromSource (reading bytes each eval) instead of FromURL")
		label    = flag.String("label", "", "run label printed in SUMMARY")
		trace    = flag.Bool("trace", false, "print per-eval TRACE JSON lines")
		warm     = flag.Bool("warm", false, "pre-populate disk caches in a throwaway ModuleCache before timing")
	)
	flag.Parse()

	if *modsFlag == "" {
		fmt.Fprintln(os.Stderr, "error: -mods is required")
		os.Exit(2)
	}
	mods := strings.Split(*modsFlag, ",")
	ctx := context.Background()

	manifest := mkManifest(*churnMiB)

	if *warm && *fsRoot != "" {
		// Prime gzipped wasm + wazero disk compilation cache in a throwaway cache,
		// then GC so the timed run starts with an empty in-memory cache.
		func() {
			throwaway := cache.NewModuleCache(0, *fsRoot, nil, nil)
			for _, m := range mods {
				if _, err := loadMod(ctx, throwaway, m, *fromSrc); err != nil {
					panic(err)
				}
			}
			for mod := range throwaway.All() {
				_ = mod.Close(ctx)
			}
		}()
		runtime.GC()
		runtime.GC()
	}

	c := cache.NewModuleCache(*lruCap, *fsRoot, nil, nil)

	var (
		mu                         sync.Mutex
		peakHeapAlloc, peakHeapSys uint64
		peakSys                    uint64
		peakRSS                    float64
		stop                       = make(chan struct{})
		done                       = make(chan struct{})
	)
	sample := func() {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		rss := procStatus("VmRSS")
		mu.Lock()
		peakHeapAlloc = max(peakHeapAlloc, ms.HeapAlloc)
		peakHeapSys = max(peakHeapSys, ms.HeapSys)
		peakSys = max(peakSys, ms.Sys)
		peakRSS = max(peakRSS, rss)
		mu.Unlock()
	}
	go func() {
		defer close(done)
		t := time.NewTicker(20 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				sample()
			}
		}
	}()

	var ms0 runtime.MemStats
	runtime.ReadMemStats(&ms0)

	lastSeen := map[string]weak.Pointer[wasi.Module]{}
	var recs []evalRec
	start := time.Now()
	i := 0
	for r := range *rounds {
		for _, m := range mods {
			alive := aliveCount(c)
			t0 := time.Now()
			hit, t1 := evalOnce(ctx, c, m, *fromSrc, manifest, lastSeen)
			t2 := time.Now()

			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			recs = append(recs, evalRec{
				I:           i,
				Round:       r,
				Mod:         m[strings.LastIndex(m, "/")+1:],
				Hit:         hit,
				GetMs:       float64(t1.Sub(t0).Microseconds()) / 1000,
				ExecMs:      float64(t2.Sub(t1).Microseconds()) / 1000,
				TotalMs:     float64(t2.Sub(t0).Microseconds()) / 1000,
				NumGC:       ms.NumGC - ms0.NumGC,
				AliveBefore: alive,
				HeapAllocMB: float64(ms.HeapAlloc) / (1 << 20),
				RSSMB:       procStatus("VmRSS"),
			})
			i++
		}
	}
	total := time.Since(start)
	sample()
	close(stop)
	<-done

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	var tot, gets []float64
	hits := 0
	for _, r := range recs {
		tot = append(tot, r.TotalMs)
		gets = append(gets, r.GetMs)
		if r.Hit {
			hits++
		}
	}

	// First eval of each module is unavoidably a miss.
	possible := len(recs) - len(mods)
	gogc := debug.SetGCPercent(-1)
	debug.SetGCPercent(gogc)

	summary := map[string]any{
		"label":           *label,
		"lru":             *lruCap,
		"src":             *fromSrc,
		"GOGC":            os.Getenv("GOGC"),
		"GOMEMLIMIT":      os.Getenv("GOMEMLIMIT"),
		"evals":           len(recs),
		"hits":            hits,
		"possibleHits":    possible,
		"misses":          len(recs) - hits,
		"numGC":           ms.NumGC - ms0.NumGC,
		"totalS":          total.Seconds(),
		"avgMs":           avg(tot),
		"p50Ms":           pct(tot, .5),
		"p95Ms":           pct(tot, .95),
		"maxMs":           slices.Max(tot),
		"getAvgMs":        avg(gets),
		"getP50Ms":        pct(gets, .5),
		"getMaxMs":        slices.Max(gets),
		"peakHeapAllocMB": float64(peakHeapAlloc) / (1 << 20),
		"peakHeapSysMB":   float64(peakHeapSys) / (1 << 20),
		"peakSysMB":       float64(peakSys) / (1 << 20),
		"peakRSSMB":       peakRSS,
		"VmHWMMB":         procStatus("VmHWM"),
	}
	b, _ := json.Marshal(summary)
	fmt.Println("SUMMARY " + string(b))
	if *trace {
		for _, r := range recs {
			b, _ := json.Marshal(r)
			fmt.Println("TRACE " + string(b))
		}
	}
}

//go:noinline
func evalOnce(ctx context.Context, c *cache.ModuleCache, m string, fromSrc bool, manifest []byte, lastSeen map[string]weak.Pointer[wasi.Module]) (bool, time.Time) {
	mod, err := loadMod(ctx, c, m, fromSrc)
	if err != nil {
		panic(err)
	}
	t1 := time.Now()
	// Compare via weak.Make so the harness never holds a strong ref to mod.
	wp := weak.Make(mod)
	hit := lastSeen[m] == wp
	lastSeen[m] = wp

	out, err := wasi.Execute(ctx, wasi.ExecParams{
		Module:  mod,
		BinName: "flight",
		Stdin:   strings.NewReader(""),
		Timeout: time.Minute,
		Env:     map[string]string{"YOKE_RELEASE": "bench", "YOKE_NAMESPACE": "default"},
	})
	if err != nil {
		panic(fmt.Errorf("%s: %w", m, err))
	}

	// Simulate per-sync heap churn (unmarshal flight output + manifest, re-encode).
	var res []any
	var outv any
	_ = json.Unmarshal(out, &outv)
	if manifest != nil {
		_ = json.Unmarshal(manifest, &res)
	}
	enc, _ := json.Marshal([]any{outv, res})
	_ = enc
	return hit, t1
}
