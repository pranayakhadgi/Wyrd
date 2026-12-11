// Temp benchmark harness (lives only under reports/, never in app source). Package main so it can call the
// unmodified handlers.go (copied verbatim from apps/worker-go/cmd/worker) directly.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"
)

type cfg struct {
	Name  string          `json:"name"`
	Kind  string          `json:"kind"`
	Input json.RawMessage `json:"input"`
	Conc  int             `json:"conc"`
	N     int             `json:"n"`
	Warm  int             `json:"warm"`
}

func q(s []float64, p float64) float64 {
	c := append([]float64(nil), s...)
	sort.Float64s(c)
	i := int(float64(len(c))*p+0.999999) - 1
	if i >= len(c) {
		i = len(c) - 1
	}
	if i < 0 {
		i = 0
	}
	return c[i]
}

func main() {
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var cfgs []cfg
	if err := json.Unmarshal(raw, &cfgs); err != nil {
		panic(err)
	}
	const trials = 5
	for _, c := range cfgs {
		h := handlers[c.Kind]
		for i := 0; i < c.Warm; i++ {
			if _, err := h(c.Input); err != nil {
				panic(err)
			}
		}
		var all, thr []float64
		for t := 0; t < trials; t++ {
			lat := make([]float64, c.N)
			jobs := make(chan int, c.N)
			for i := 0; i < c.N; i++ {
				jobs <- i
			}
			close(jobs)
			var wg sync.WaitGroup
			t0 := time.Now()
			for w := 0; w < c.Conc; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range jobs {
						s := time.Now()
						if _, err := h(c.Input); err != nil {
							panic(err)
						}
						lat[i] = float64(time.Since(s)) / 1e6
					}
				}()
			}
			wg.Wait()
			thr = append(thr, float64(c.N)/time.Since(t0).Seconds())
			all = append(all, lat...)
		}
		sort.Float64s(thr)
		mn, mx := q(all, 0), q(all, 1)
		out, _ := json.Marshal(map[string]any{"lang": "go", "name": c.Name, "kind": c.Kind, "conc": c.Conc, "n": c.N, "trials": trials,
			"lat_median_ms": q(all, .5), "lat_p95_ms": q(all, .95), "lat_min_ms": mn, "lat_max_ms": mx,
			"thr_median_per_s": thr[trials/2], "thr_min_per_s": thr[0], "thr_max_per_s": thr[trials-1]})
		fmt.Println(string(out))
	}
}
