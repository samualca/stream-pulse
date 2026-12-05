// cacheprobe measures matched reads at fixed offered load against one stable API replica.
package main

import (
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

type sample struct {
	mode    int
	elapsed time.Duration
	valid   bool
}
type summary struct {
	Count int     `json:"count"`
	Mean  float64 `json:"mean_ms"`
	P95   float64 `json:"p95_ms"`
}

func main() {
	url := flag.String("url", "", "analyze URL with stream query parameter")
	rate := flag.Int("rate", 500, "combined requests per second")
	seconds := flag.Int("seconds", 60, "test duration")
	flag.Parse()
	if *url == "" || *rate < 1 || *seconds < 1 {
		log.Fatal("expected URL, positive rate and duration")
	}
	client := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 16, MaxIdleConns: 16}}
	defer client.CloseIdleConnections()
	paths := []string{*url + "&cache=off", *url + "&cache=on"}
	get := func(mode int) ([32]byte, string, error) {
		res, err := client.Get(paths[mode])
		if err != nil {
			return [32]byte{}, "", err
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil {
			return [32]byte{}, "", err
		}
		if res.StatusCode != 200 {
			return [32]byte{}, "", fmt.Errorf("http %d", res.StatusCode)
		}
		return sha256.Sum256(data), res.Header.Get("X-Analysis-Cache"), nil
	}
	expected, _, err := get(0)
	if err != nil {
		log.Fatal(err)
	}
	digest, _, err := get(1)
	if err != nil || digest != expected {
		log.Fatal("unequal warmup responses")
	}
	n := *rate * *seconds
	jobs := make(chan int, 64)
	results := make(chan sample, n)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for mode := range jobs {
				t := time.Now()
				hash, cache, err := get(mode)
				valid := err == nil && hash == expected && (mode == 0 && cache == "bypass" || mode == 1 && cache == "hit")
				results <- sample{mode, time.Since(t), valid}
			}
		}()
	}
	t0 := time.Now()
	for i := 0; i < n; i++ {
		time.Sleep(time.Until(t0.Add(time.Duration(i) * time.Second / time.Duration(*rate))))
		// Reverse the order of every second pair to balance drift.
		mode := []int{0, 1, 1, 0}[i%4]
		jobs <- mode
	}
	close(jobs)
	wg.Wait()
	close(results)
	elapsed := time.Since(t0).Seconds()
	vals := [2][]float64{}
	bad := 0
	for v := range results {
		if !v.valid {
			bad++
			continue
		}
		vals[v.mode] = append(vals[v.mode], float64(v.elapsed)/float64(time.Millisecond))
	}
	stats := [2]summary{}
	for mode, v := range vals {
		if len(v) == 0 {
			log.Fatal("no successful samples")
		}
		sort.Float64s(v)
		sum := 0.
		for _, x := range v {
			sum += x
		}
		stats[mode] = summary{len(v), sum / float64(len(v)), v[(95*len(v)+99)/100-1]}
	}
	target := strings.Split(*url, "?")[0]
	_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"endpoint": target, "rate": *rate, "seconds": elapsed, "errors": bad, "sha256": fmt.Sprintf("%x", expected), "off": stats[0], "on": stats[1], "reduction_pct": 100 * (1 - stats[1].Mean/stats[0].Mean)})
	if bad != 0 {
		os.Exit(1)
	}
}
