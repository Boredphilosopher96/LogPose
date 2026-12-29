package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

var recallTargets = []float64{0.90, 0.95, 0.99}

func runVectors(ctx context.Context, c config, s *server, store VectorStore, set *vectorSet, r *Report) error {
	if err := store.CreateVectors(ctx, set.Dims); err != nil {
		return err
	}
	var err error
	r.Load, err = load(ctx, s, set.Rows, 200, func(from, to int) error {
		rows := make([]VectorRow, 0, to-from)
		for i := from; i < to; i++ {
			rows = append(rows, set.row(i))
		}
		return store.PutVectors(ctx, rows)
	}, store.SettleVectors)
	if err != nil {
		return err
	}
	if c.limits.BuildCPUs != "" {
		if err := s.moveTo(ctx, c.limits.ServerCPUs); err != nil {
			return err
		}
		err := waitFor(ctx, 15*time.Minute, func() error {
			ids, err := store.Search(ctx, set.query(0), topK, 10*topK, nil)
			if err == nil && len(ids) < topK {
				err = fmt.Errorf("a restarted server returned %d rows", len(ids))
			}
			return err
		})
		if err != nil {
			return err
		}
		if _, _, err := s.awaitIdle(ctx, time.Now()); err != nil {
			return err
		}
	}
	prime(c, s, func(rng *rand.Rand) error {
		vc := set.Cases[rng.IntN(len(set.Cases))]
		_, err := store.Search(ctx, set.query(rng.IntN(queryCount)), topK, 4*topK, vc.Filter)
		return err
	})
	for i, vc := range set.Cases {
		result, err := measureCase(ctx, c, s, store, set, i)
		if err != nil {
			return fmt.Errorf("%s: %w", vc.Name, err)
		}
		r.Vectors = append(r.Vectors, result)
	}
	store.ReadYourWrites(true)
	effort := r.Vectors[0].Points[1].Effort // recall 0.95
	if r.Churn, err = measureChurn(ctx, c, s, store, set, effort); err != nil {
		return fmt.Errorf("churn: %w", err)
	}
	if r.Freshness, err = measureFreshness(ctx, store, set, effort); err != nil {
		return fmt.Errorf("freshness: %w", err)
	}
	return ctx.Err()
}

// measureCase raises the effort until the highest recall target is met, then
// measures throughput at the cheapest effort for each target.
func measureCase(ctx context.Context, c config, s *server, store VectorStore, set *vectorSet, at int) (VectorResult, error) {
	vc := set.Cases[at]
	result := VectorResult{Case: vc.Name}
	for _, effort := range store.Efforts() {
		point, err := sweep(ctx, store, set, at, effort)
		if err != nil {
			return result, err
		}
		logf("%-12s effort %3d: recall %.4f  p50 %.2f  p99 %.2f ms  short %d", vc.Name, effort, point.Recall, point.P50, point.P99, point.Short)
		result.Sweep = append(result.Sweep, point)
		if point.Recall >= slices.Max(recallTargets) {
			break
		}
	}
	for _, target := range recallTargets {
		place := slices.IndexFunc(result.Sweep, func(p SweepPoint) bool { return p.Recall >= target })
		met := place >= 0
		if !met {
			place = len(result.Sweep) - 1
		}
		chosen := result.Sweep[place]
		op := OperatingPoint{Target: target, Met: met, Effort: chosen.Effort, Recall: chosen.Recall}
		if n := len(result.Points); n > 0 && result.Points[n-1].Effort == op.Effort {
			op.Runs = result.Points[n-1].Runs // same setting, already measured
		} else {
			for _, clients := range c.vectorClients {
				st := closedLoop(clients, warmup, c.window, s.cpuTime, func(rng *rand.Rand) error {
					_, err := store.Search(ctx, set.query(rng.IntN(queryCount)), topK, op.Effort, vc.Filter)
					return err
				})
				logf("%-12s recall %.2f, %2d clients: %6.0f/s  p50 %.2f  p99 %.2f ms  errors %d  cores %.1f+%.1f %s",
					vc.Name, target, clients, st.QPS, st.P50, st.P99, st.Errors, st.ServerCores, st.ClientCores, st.FirstError)
				op.Runs = append(op.Runs, st)
				if ctx.Err() != nil {
					return result, ctx.Err()
				}
			}
		}
		result.Points = append(result.Points, op)
	}
	return result, nil
}

func sweep(ctx context.Context, store VectorStore, set *vectorSet, at, effort int) (SweepPoint, error) {
	point := SweepPoint{Effort: effort}
	hits := 0
	took := make([]time.Duration, queryCount)
	for q := range queryCount {
		start := time.Now()
		ids, err := store.Search(ctx, set.query(q), topK, effort, set.Cases[at].Filter)
		took[q] = time.Since(start)
		if err != nil {
			return point, err
		}
		if len(ids) < topK {
			point.Short++
		}
		hits += set.hits(at, q, ids)
	}
	point.Recall = float64(hits) / (queryCount * topK)
	st := summarize(took)
	point.P50, point.P99 = st.P50, st.P99
	return point, nil
}

// measureChurn searches while one client rewrites rows at a fixed rate. The
// rewrites keep each row's contents, so the exact answers stay valid.
func measureChurn(ctx context.Context, c config, s *server, store VectorStore, set *vectorSet, effort int) (*ChurnResult, error) {
	const rate, batch, clients = 500, 50, 4
	writing, cancel := context.WithCancel(ctx)
	defer cancel()
	var written atomic.Int64
	var writeErr error
	var wg sync.WaitGroup
	start := time.Now()
	wg.Go(func() {
		tick := time.NewTicker(time.Second * batch / rate)
		defer tick.Stop()
		rng := rand.New(rand.NewPCG(9, 9))
		for {
			select {
			case <-writing.Done():
				return
			case <-tick.C:
			}
			rows := make([]VectorRow, batch)
			from := rng.IntN(set.Rows - batch)
			for i := range rows {
				rows[i] = set.row(from + i)
			}
			if err := store.PutVectors(ctx, rows); err != nil {
				writeErr = err
				return
			}
			written.Add(batch)
		}
	})
	var hits, searches atomic.Int64
	st := closedLoop(clients, warmup, 2*c.window, s.cpuTime, func(rng *rand.Rand) error {
		q := rng.IntN(queryCount)
		ids, err := store.Search(ctx, set.query(q), topK, effort, nil)
		if err == nil {
			hits.Add(int64(set.hits(0, q, ids)))
			searches.Add(1)
		}
		return err
	})
	achieved := float64(written.Load()) / time.Since(start).Seconds()
	cancel()
	wg.Wait()
	if writeErr != nil {
		return nil, writeErr
	}
	result := &ChurnResult{Effort: effort, TargetWriteRate: rate, AchievedRate: achieved, Search: st}
	if n := searches.Load(); n > 0 {
		result.RecallDuringLoad = float64(hits.Load()) / topK / float64(n)
	}
	logf("churn: %.0f rows/s written, search %.0f/s  p99 %.2f ms  recall %.4f  errors %d %s", achieved, st.QPS, st.P99, result.RecallDuringLoad, st.Errors, st.FirstError)
	return result, nil
}

// measureFreshness times each new row from its acknowledgement until a search
// for its own vector returns it.
func measureFreshness(ctx context.Context, store VectorStore, set *vectorSet, effort int) (*Stats, error) {
	const probes, limit = 20, 30 * time.Second
	rng := rand.New(rand.NewPCG(11, 11))
	var took []time.Duration
	for p := range probes {
		vector := make([]float32, set.Dims)
		for i := range vector {
			vector[i] = float32(rng.NormFloat64())
		}
		id := int64(set.Rows + p)
		if err := store.PutVectors(ctx, []VectorRow{{ID: id, Vector: vector}}); err != nil {
			return nil, err
		}
		start := time.Now()
		for {
			ids, err := store.Search(ctx, vector, topK, effort, nil)
			if err != nil {
				return nil, err
			}
			if slices.Contains(ids, id) {
				break
			}
			if time.Since(start) > limit {
				return nil, fmt.Errorf("row %d not searchable after %v", id, limit)
			}
		}
		took = append(took, time.Since(start))
	}
	st := summarize(took)
	logf("write to searchable: p50 %.1f ms, max %.1f ms", st.P50, st.Max)
	return &st, nil
}
