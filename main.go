package main

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type Config struct {
	RequestFile string
	URL         string
	Workers     int
	Rate        int
	Timeout     int
	Repeat      int
	Verbose     bool
}

type Result struct {
	Status   int
	Body     []byte
	Duration time.Duration
	Error    error
}

type Stats struct {
	Total    atomic.Int64
	Success  atomic.Int64
	Errors   atomic.Int64
	Start    time.Time
}

func (s *Stats) Print() {
	elapsed := time.Since(s.Start).Seconds()
	total := s.Total.Load()
	rps := float64(total) / elapsed
	fmt.Printf("\r[*] Sent: %d | OK: %d | Err: %d | RPS: %.0f | Elapsed: %.1fs  ",
		total, s.Success.Load(), s.Errors.Load(), rps, elapsed)
}

func newHTTPClient(timeoutSec int) *http.Client {
	tr := &http.Transport{
		TLSClientConfig:     &tls.Config{InsecureSkipVerify: true},
		MaxIdleConns:        10000,
		MaxIdleConnsPerHost: 10000,
		MaxConnsPerHost:     0,
		IdleConnTimeout:     90 * time.Second,
		DisableKeepAlives:   false,
		ForceAttemptHTTP2:   true,
	}
	return &http.Client{
		Transport: tr,
		Timeout:   time.Duration(timeoutSec) * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func loadLines(path string) ([][]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var lines [][]byte
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1024*1024), 1024*1024)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		cp := make([]byte, len(line))
		copy(cp, line)
		lines = append(lines, cp)
	}
	return lines, sc.Err()
}

func worker(
	id int,
	jobs <-chan []byte,
	client *http.Client,
	url string,
	stats *Stats,
	verbose bool,
	wg *sync.WaitGroup,
) {
	defer wg.Done()
	for body := range jobs {
		start := time.Now()
		req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			stats.Errors.Add(1)
			stats.Total.Add(1)
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "*/*")
		req.Header.Set("User-Agent", "blaster/1.0")

		resp, err := client.Do(req)
		dur := time.Since(start)
		stats.Total.Add(1)

		if err != nil {
			stats.Errors.Add(1)
			if verbose {
				fmt.Fprintf(os.Stderr, "\n[!] worker=%d err=%v\n", id, err)
			}
			continue
		}
		statusCode := resp.StatusCode
		resp.Body.Close()
		stats.Success.Add(1)

		if verbose {
			fmt.Printf("\n[+] %d  %dms  %s\n", statusCode, dur.Milliseconds(), url)
		}
	}
}

func main() {
	cfg := Config{}
	flag.StringVar(&cfg.RequestFile, "f", "", "Path to file containing JSON bodies (one per line)")
	flag.StringVar(&cfg.URL, "u", "", "Target URL")
	flag.IntVar(&cfg.Workers, "w", 200, "Number of concurrent workers")
	flag.IntVar(&cfg.Rate, "rate", 0, "Max requests/sec (0 = unlimited)")
	flag.IntVar(&cfg.Timeout, "t", 10, "HTTP timeout in seconds")
	flag.IntVar(&cfg.Repeat, "n", 1, "How many times to send each body")
	flag.BoolVar(&cfg.Verbose, "v", false, "Print each result")
	flag.Parse()

	if cfg.URL == "" || cfg.RequestFile == "" {
		fmt.Fprintln(os.Stderr, "Usage: blaster -u <url> -f <bodies.txt> [-w 200] [-rate 0] [-t 10] [-v]")
		os.Exit(1)
	}

	bodies, err := loadLines(cfg.RequestFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to read file: %v\n", err)
		os.Exit(1)
	}
	if len(bodies) == 0 {
		fmt.Fprintln(os.Stderr, "request file is empty")
		os.Exit(1)
	}

	fmt.Printf("[*] Target  : %s\n", cfg.URL)
	fmt.Printf("[*] Bodies  : %d (x%d = %d total)\n", len(bodies), cfg.Repeat, len(bodies)*cfg.Repeat)
	fmt.Printf("[*] Workers : %d\n", cfg.Workers)
	if cfg.Rate > 0 {
		fmt.Printf("[*] Rate    : %d req/s\n", cfg.Rate)
	}
	fmt.Println()

	client := newHTTPClient(cfg.Timeout)
	jobs := make(chan []byte, cfg.Workers*4)
	stats := &Stats{Start: time.Now()}

	var wg sync.WaitGroup
	for i := 0; i < cfg.Workers; i++ {
		wg.Add(1)
		go worker(i, jobs, client, cfg.URL, stats, cfg.Verbose, &wg)
	}

	// ticker for live stats
	ticker := time.NewTicker(200 * time.Millisecond)
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-ticker.C:
				stats.Print()
			case <-done:
				return
			}
		}
	}()

	// rate limiter
	var limiter <-chan time.Time
	if cfg.Rate > 0 {
		limiter = time.Tick(time.Second / time.Duration(cfg.Rate))
	}

	for i := 0; i < cfg.Repeat; i++ {
		for _, body := range bodies {
			if cfg.Rate > 0 {
				<-limiter
			}
			jobs <- body
		}
	}
	close(jobs)

	wg.Wait()
	ticker.Stop()
	close(done)

	elapsed := time.Since(stats.Start).Seconds()
	total := stats.Total.Load()
	fmt.Printf("\n\n[=] Done in %.2fs\n", elapsed)
	fmt.Printf("[=] Total   : %d\n", total)
	fmt.Printf("[=] Success : %d\n", stats.Success.Load())
	fmt.Printf("[=] Errors  : %d\n", stats.Errors.Load())
	fmt.Printf("[=] Avg RPS : %.0f\n", float64(total)/elapsed)
}
