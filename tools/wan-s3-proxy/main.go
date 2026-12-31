package main

import (
	"encoding/json"
	"flag"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type Stats struct {
	mu                   sync.Mutex
	Requests             int64            `json:"requests"`
	ByMethod             map[string]int64 `json:"by_method"`
	ByR2Class            map[string]int64 `json:"by_r2_class"`
	BytesIn              int64            `json:"bytes_in"`
	BytesOut             int64            `json:"bytes_out"`
	StatusCodes          map[string]int64 `json:"status_codes"`
	InjectedDelayMsTotal int64            `json:"injected_delay_ms_total"`
	RttMs                int              `json:"rtt_ms"`
	JitterMs             int              `json:"jitter_ms"`
}

func newStats(rttMs, jitterMs int) *Stats {
	return &Stats{
		ByMethod:    make(map[string]int64),
		ByR2Class:   make(map[string]int64),
		StatusCodes: make(map[string]int64),
		RttMs:       rttMs,
		JitterMs:    jitterMs,
	}
}

func classifyR2(method, path, rawQuery string) string {
	switch method {
	case "PUT", "POST":
		return "class_a"
	case "DELETE":
		return "delete"
	case "HEAD":
		return "class_b"
	case "GET":
		if rawQuery != "" {
			q, err := url.ParseQuery(rawQuery)
			if err == nil {
				if q.Has("list-type") || q.Has("prefix") || q.Has("delimiter") || q.Has("uploads") {
					return "class_a"
				}
			}
		}
		// Bucket root GET is ListObjects
		trimmed := path
		for len(trimmed) > 0 && trimmed[0] == '/' {
			trimmed = trimmed[1:]
		}
		for len(trimmed) > 0 && trimmed[len(trimmed)-1] == '/' {
			trimmed = trimmed[:len(trimmed)-1]
		}
		if trimmed == "" || !func() bool {
			for i := 0; i < len(trimmed); i++ {
				if trimmed[i] == '/' {
					return true
				}
			}
			return false
		}() {
			return "class_a"
		}
		return "class_b"
	default:
		return "class_b"
	}
}

func (s *Stats) Record(method, path, rawQuery string, statusCode int, bytesIn, bytesOut, delayMs int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Requests++
	s.ByMethod[method]++
	s.ByR2Class[classifyR2(method, path, rawQuery)]++
	s.BytesIn += bytesIn
	s.BytesOut += bytesOut
	s.StatusCodes[strconv.Itoa(statusCode)]++
	s.InjectedDelayMsTotal += delayMs
}

func (s *Stats) Snapshot() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	bc := make(map[string]int64, len(s.ByR2Class))
	for k, v := range s.ByR2Class {
		bc[k] = v
	}
	bm := make(map[string]int64, len(s.ByMethod))
	for k, v := range s.ByMethod {
		bm[k] = v
	}
	sc := make(map[string]int64, len(s.StatusCodes))
	for k, v := range s.StatusCodes {
		sc[k] = v
	}
	return map[string]any{
		"requests":                s.Requests,
		"by_method":               bm,
		"by_r2_class":             bc,
		"bytes_in":                s.BytesIn,
		"bytes_out":               s.BytesOut,
		"status_codes":            sc,
		"injected_delay_ms_total": s.InjectedDelayMsTotal,
		"rtt_ms":                  s.RttMs,
		"jitter_ms":               s.JitterMs,
	}
}

func (s *Stats) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Requests = 0
	s.ByMethod = make(map[string]int64)
	s.ByR2Class = make(map[string]int64)
	s.BytesIn = 0
	s.BytesOut = 0
	s.StatusCodes = make(map[string]int64)
	s.InjectedDelayMsTotal = 0
}

type countingReadCloser struct {
	rc io.ReadCloser
	n  atomic.Int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.rc.Read(p)
	if n > 0 {
		c.n.Add(int64(n))
	}
	return n, err
}

func (c *countingReadCloser) Close() error {
	return c.rc.Close()
}

type statusCountingWriter struct {
	http.ResponseWriter
	statusCode int
	bytesOut   int64
	wroteHdr   bool
}

func (w *statusCountingWriter) WriteHeader(code int) {
	if !w.wroteHdr {
		w.statusCode = code
		w.wroteHdr = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusCountingWriter) Write(p []byte) (int, error) {
	if !w.wroteHdr {
		w.statusCode = http.StatusOK
		w.wroteHdr = true
	}
	n, err := w.ResponseWriter.Write(p)
	w.bytesOut += int64(n)
	return n, err
}

func (w *statusCountingWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func computeDelayMs(rttMs, jitterMs int) int64 {
	if rttMs <= 0 && jitterMs <= 0 {
		return 0
	}
	d := rttMs
	if jitterMs > 0 {
		// uniform in [-jitterMs, +jitterMs]
		d += rand.IntN(2*jitterMs+1) - jitterMs
	}
	if d < 0 {
		d = 0
	}
	return int64(d)
}

func statsMux(stats *Stats) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/__stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(stats.Snapshot())
	})
	mux.HandleFunc("/__reset", func(w http.ResponseWriter, r *http.Request) {
		stats.Reset()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{\"ok\":true}\n"))
	})
	return mux
}

func main() {
	listenAddr := flag.String("listen", "127.0.0.1:19000", "listen address")
	upstreamRaw := flag.String("upstream", "http://127.0.0.1:9000", "upstream S3 URL")
	rttMs := flag.Int("rtt-ms", 0, "simulated WAN RTT in milliseconds")
	jitterMs := flag.Int("jitter-ms", 0, "simulated WAN jitter (+/- ms)")
	statsPort := flag.Int("stats-port", 0, "optional dedicated stats port on 127.0.0.1")
	flag.Parse()

	upstreamURL, err := url.Parse(*upstreamRaw)
	if err != nil {
		log.Fatalf("invalid upstream URL %q: %v", *upstreamRaw, err)
	}

	stats := newStats(*rttMs, *jitterMs)

	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 60 * time.Second,
		}).DialContext,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		DisableCompression:    true,
		ForceAttemptHTTP2:     false,
	}

	proxy := &httputil.ReverseProxy{
		Transport: transport,
		Director: func(req *http.Request) {
			req.URL.Scheme = upstreamURL.Scheme
			req.URL.Host = upstreamURL.Host
			// Preserve req.Host for AWS SigV4 verification!
			if _, ok := req.Header["User-Agent"]; !ok {
				req.Header.Set("User-Agent", "")
			}
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			log.Printf("proxy error %s %s: %v", r.Method, r.URL.Path, err)
			w.WriteHeader(http.StatusBadGateway)
		},
	}

	smux := statsMux(stats)

	if *statsPort > 0 {
		statsAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(*statsPort))
		go func() {
			srv := &http.Server{
				Addr:              statsAddr,
				Handler:           smux,
				ReadHeaderTimeout: 10 * time.Second,
			}
			log.Printf("stats listening on http://%s", statsAddr)
			if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Printf("stats server error: %v", err)
			}
		}()
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/__stats" || r.URL.Path == "/__reset" {
			smux.ServeHTTP(w, r)
			return
		}

		delayMs := computeDelayMs(*rttMs, *jitterMs)
		if delayMs > 0 {
			timer := time.NewTimer(time.Duration(delayMs) * time.Millisecond)
			select {
			case <-timer.C:
			case <-r.Context().Done():
				timer.Stop()
				return
			}
		}

		var crc *countingReadCloser
		if r.Body != nil {
			crc = &countingReadCloser{rc: r.Body}
			r.Body = crc
		}
		scw := &statusCountingWriter{ResponseWriter: w, statusCode: http.StatusOK}

		proxy.ServeHTTP(scw, r)

		var bytesIn int64
		if crc != nil {
			bytesIn = crc.n.Load()
		}
		stats.Record(r.Method, r.URL.Path, r.URL.RawQuery, scw.statusCode, bytesIn, scw.bytesOut, delayMs)
	})

	srv := &http.Server{
		Addr:              *listenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	log.Printf("wan-s3-proxy listening on http://%s -> %s (rtt=%dms jitter=%dms)", *listenAddr, *upstreamRaw, *rttMs, *jitterMs)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("listen error: %v", err)
	}
}
