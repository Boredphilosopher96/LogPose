package main

import (
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Stats summarizes one closed-loop run. Each worker sends its next request
// when the previous one returns, so latency excludes any client-side queueing.
type Stats struct {
	Clients    int     `json:"clients"`
	Seconds    float64 `json:"seconds"`
	Ops        int     `json:"ops"`
	Errors     int     `json:"errors"`
	FirstError string  `json:"first_error,omitempty"`
	QPS        float64 `json:"qps"`
	P50        float64 `json:"p50_ms"`
	P95        float64 `json:"p95_ms"`
	P99        float64 `json:"p99_ms"`
	P999       float64 `json:"p999_ms"`
	Max        float64 `json:"max_ms"`
	// Cores each side kept busy. A client near its allotment is the bottleneck.
	ServerCores float64 `json:"server_cores"`
	ClientCores float64 `json:"client_cores"`
}

func clientCPU() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// closedLoop runs op from clients workers for a warm-up and then a measured
// window. serverCPU reports the server's total CPU time so far.
func closedLoop(clients int, warmup, window time.Duration, serverCPU func() time.Duration, op func(rng *rand.Rand) error) Stats {
	var measuring, stop atomic.Bool
	latencies := make([][]time.Duration, clients)
	errors := make([]int, clients)
	var firstError atomic.Pointer[string]
	var wg sync.WaitGroup
	for w := range clients {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(7, uint64(w)))
			for !stop.Load() {
				counted := measuring.Load()
				start := time.Now()
				err := op(rng)
				took := time.Since(start)
				if !counted {
					continue
				}
				if err != nil {
					errors[w]++
					msg := err.Error()
					firstError.CompareAndSwap(nil, &msg)
					continue
				}
				latencies[w] = append(latencies[w], took)
			}
		})
	}
	time.Sleep(warmup)
	serverBefore, clientBefore, start := serverCPU(), clientCPU(), time.Now()
	measuring.Store(true)
	time.Sleep(window)
	serverUsed, clientUsed := serverCPU()-serverBefore, clientCPU()-clientBefore
	elapsed := time.Since(start)
	stop.Store(true)
	wg.Wait()

	// Requests still running when the window closed finish a little later, so
	// throughput counts them over the time until the last one returned.
	total := time.Since(start)
	s := summarize(slices.Concat(latencies...))
	s.Clients, s.Seconds = clients, total.Seconds()
	s.QPS = float64(s.Ops) / total.Seconds()
	s.ServerCores = serverUsed.Seconds() / elapsed.Seconds()
	s.ClientCores = clientUsed.Seconds() / elapsed.Seconds()
	for _, n := range errors {
		s.Errors += n
	}
	if msg := firstError.Load(); msg != nil {
		s.FirstError = *msg
	}
	return s
}

func summarize(all []time.Duration) Stats {
	if len(all) == 0 {
		return Stats{}
	}
	slices.Sort(all)
	at := func(p float64) float64 {
		return all[min(int(p*float64(len(all))), len(all)-1)].Seconds() * 1000
	}
	return Stats{Ops: len(all), P50: at(0.50), P95: at(0.95), P99: at(0.99), P999: at(0.999), Max: at(1)}
}

// parallel splits [0, n) into batches and runs work on them from workers
// goroutines, returning the first error.
func parallel(n, batch, workers int, work func(from, to int) error) error {
	var next atomic.Int64
	var failed atomic.Pointer[error]
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for failed.Load() == nil {
				from := int(next.Add(int64(batch))) - batch
				if from >= n {
					return
				}
				if err := work(from, min(from+batch, n)); err != nil {
					failed.CompareAndSwap(nil, &err)
					return
				}
			}
		})
	}
	wg.Wait()
	if err := failed.Load(); err != nil {
		return *err
	}
	return nil
}
