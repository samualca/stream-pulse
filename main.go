package main

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"io"
	"log"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"syscall"
	"time"
)

var (
	streamName = regexp.MustCompile("^[A-Za-z0-9_-]{1,48}$")
	requests   = promauto.NewCounterVec(prometheus.CounterOpts{Name: "pulse_requests_total", Help: "Completed application requests."}, []string{"route", "status"})
	latency    = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "pulse_request_seconds", Help: "Handler duration.", Buckets: []float64{.00025, .0005, .001, .002, .005, .01, .025, .05, .1, .25, .5, 1, 3}}, []string{"route"})
	anomalies  = promauto.NewCounter(prometheus.CounterOpts{Name: "pulse_anomalies_total", Help: "Scored anomalous observations."})
	scored     = promauto.NewCounter(prometheus.CounterOpts{Name: "pulse_scored_total", Help: "Observations with a full baseline."})
	cacheReads = promauto.NewCounterVec(prometheus.CounterOpts{Name: "pulse_cache_reads_total", Help: "Outcomes of analysis lookup."}, []string{"result"})
)

type outcome struct {
	a   Analysis
	err error
}
type work struct {
	ctx    context.Context
	stream string
	event  Event
	result chan outcome
}
type service struct {
	store storage
	queue chan work
}

func (s service) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-s.queue:
			a, err := s.store.append(job.ctx, job.stream, job.event)
			if err == nil && a.Ready {
				scored.Inc()
				if a.Anomaly {
					anomalies.Inc()
				}
			}
			job.result <- outcome{a, err}
		}
	}
}
func observe(route string, fn func(http.ResponseWriter, *http.Request) int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		status := fn(w, r)
		latency.WithLabelValues(route).Observe(time.Since(start).Seconds())
		requests.WithLabelValues(route, strconv.Itoa(status)).Inc()
	}
}
func fail(w http.ResponseWriter, code int) int {
	http.Error(w, http.StatusText(code), code)
	return code
}
func (s service) ingest(w http.ResponseWriter, r *http.Request) int {
	stream := r.URL.Query().Get("stream")
	if !streamName.MatchString(stream) {
		return fail(w, 400)
	}
	var in struct {
		Timestamp time.Time `json:"timestamp"`
		CPU       *float64  `json:"cpu"`
		RPS       *float64  `json:"rps"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil || dec.Decode(new(any)) != io.EOF || in.Timestamp.IsZero() || in.CPU == nil || in.RPS == nil || *in.CPU < 0 || *in.CPU > 100 || *in.RPS < 0 || *in.RPS > 1e12 {
		return fail(w, 400)
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	job := work{ctx, stream, Event{in.Timestamp, *in.CPU, *in.RPS}, make(chan outcome, 1)}
	select {
	case s.queue <- job:
	case <-ctx.Done():
		return fail(w, 503)
	}
	select {
	case res := <-job.result:
		if res.err != nil {
			return fail(w, 503)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(res.a)
		return 200
	case <-ctx.Done():
		return fail(w, 503)
	}
}
func (s service) inspect(w http.ResponseWriter, r *http.Request) int {
	q := r.URL.Query()
	if !streamName.MatchString(q.Get("stream")) || (q.Get("cache") != "" && q.Get("cache") != "off" && q.Get("cache") != "on") {
		return fail(w, 400)
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	data, mode, err := s.store.read(ctx, q.Get("stream"), q.Get("cache") != "off")
	cacheReads.WithLabelValues(mode).Inc()
	if errors.Is(err, errEmpty) {
		return fail(w, 404)
	}
	if err != nil {
		return fail(w, 503)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Analysis-Cache", mode)
	_, _ = w.Write(data)
	return 200
}
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	db := redis.NewClient(&redis.Options{Addr: os.Getenv("REDIS_ADDR"), MaxRetries: -1})
	defer db.Close()
	s := service{storage{db}, make(chan work, 128)}
	for i := 0; i < 8; i++ {
		go s.worker(ctx)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("POST /metrics", observe("ingest", s.ingest))
	mux.HandleFunc("GET /analyze", observe("analyze", s.inspect))
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		if s.store.ready(r.Context()) != nil {
			fail(w, 503)
			return
		}
		w.WriteHeader(200)
	})
	mux.HandleFunc("GET /live", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	debug := http.NewServeMux()
	debug.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	admin := &http.Server{Addr: ":6060", Handler: debug, ReadHeaderTimeout: 3 * time.Second}
	go func() {
		if err := admin.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Print(err)
		}
	}()
	srv := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		drain, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = admin.Shutdown(drain)
		_ = srv.Shutdown(drain)
	}()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
