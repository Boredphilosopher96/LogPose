package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync/atomic"
)

// docOp is one measured document operation.
type docOp struct {
	name string
	run  func(rng *rand.Rand) error
}

// runDocs loads the rows, proves the answers are right, and then measures
// read-only operations before any that write, so every system answers index
// queries from the same settled state.
func runDocs(ctx context.Context, c config, s *server, store DocStore, r *Report) error {
	set := docSet{rows: int64(c.rows)}
	if err := store.CreateDocs(ctx); err != nil {
		return err
	}
	check, err := s.checkDurability(systems[c.system].log, 50, func(i int) error {
		return store.PutDocs(ctx, []Doc{set.doc(int64(i), 0)})
	})
	if err != nil {
		return err
	}
	r.Check = &check
	logf("durability check: %+v", check)
	if c.durability == Fsync && check.LogSyncs < check.Writes && check.RingSyncs < check.Writes && check.SyncOpenLogs == 0 {
		return errors.New("the server acknowledged writes it had not synced")
	}

	r.Load, err = load(ctx, s, c.rows, 100, func(from, to int) error {
		rows := make([]Doc, 0, to-from)
		for k := from; k < to; k++ {
			rows = append(rows, set.doc(int64(k), 0))
		}
		return store.PutDocs(ctx, rows)
	}, store.SettleDocs)
	if err != nil {
		return err
	}
	if err := validateDocs(ctx, set, store); err != nil {
		return fmt.Errorf("wrong answer: %w", err)
	}
	logf("answers verified")

	var version atomic.Uint64
	write := func(key int64) error {
		return store.PutDocs(ctx, []Doc{set.doc(key, version.Add(1))})
	}
	get := func(key int64) error {
		_, err := store.Get(ctx, key)
		return err
	}
	mixed := func(readPercent int) func(*rand.Rand) error {
		return func(rng *rand.Rand) error {
			key := rng.Int64N(set.rows)
			if rng.IntN(100) < readPercent {
				return get(key)
			}
			return write(key)
		}
	}
	width := set.scoreWidth()
	reads := []docOp{
		{"point read", func(rng *rand.Rand) error { return get(rng.Int64N(set.rows)) }},
		{"100 random keys", func(rng *rand.Rand) error {
			docs, err := store.GetMany(ctx, set.randomKeys(rng))
			if err == nil && len(docs) != resultRows {
				err = fmt.Errorf("%d keys returned %d rows", resultRows, len(docs))
			}
			return err
		}},
		{"primary key range, 100 rows", func(rng *rand.Rand) error {
			from, to := set.randomRange(rng)
			docs, err := store.Scan(ctx, from, to)
			if err == nil && len(docs) != resultRows {
				err = fmt.Errorf("range returned %d rows", len(docs))
			}
			return err
		}},
		{"index equality, ~100 rows", func(rng *rand.Rand) error {
			_, err := store.ByCategory(ctx, int32(rng.Int64N(set.categories())))
			return err
		}},
		{"index range, ~100 rows", func(rng *rand.Rand) error {
			from := rng.Int64N(scoreSpan - width)
			_, err := store.ByScore(ctx, from, from+width)
			return err
		}},
		{"two predicates, ~100 rows", func(rng *rand.Rand) error {
			from := rng.Int64N(scoreSpan - width*buckets)
			_, err := store.ByBucketScore(ctx, rng.Int32N(buckets), from, from+width*buckets)
			return err
		}},
	}
	writes := []docOp{
		{"95% read, 5% write", mixed(95)},
		{"50% read, 50% write", mixed(50)},
		{"durable point write", func(rng *rand.Rand) error { return write(rng.Int64N(set.rows)) }},
	}
	for _, op := range reads {
		prime(c, s, op.run)
	}
	for _, op := range reads {
		r.Docs = append(r.Docs, measureDocs(c, s, op))
	}
	store.ReadYourWrites(true)
	prime(c, s, writes[1].run)
	for _, op := range writes {
		r.Docs = append(r.Docs, measureDocs(c, s, op))
	}
	return ctx.Err()
}

// prime runs an operation unmeasured until caches are warm and just-in-time
// compilers have seen it.
func prime(c config, s *server, op func(*rand.Rand) error) {
	if errors.Is(op(rand.New(rand.NewPCG(1, 1))), ErrUnsupported) {
		return
	}
	closedLoop(16, 0, c.window, s.cpuTime, op)
}

func measureDocs(c config, s *server, op docOp) DocResult {
	result := DocResult{Operation: op.name}
	if errors.Is(op.run(rand.New(rand.NewPCG(1, 1))), ErrUnsupported) {
		logf("%-30s unsupported", op.name)
		result.Unsupported = true
		return result
	}
	for _, clients := range c.docClients {
		st := closedLoop(clients, warmup, c.window, s.cpuTime, op.run)
		logf("%-30s %3d clients: %8.0f/s  p50 %.2f  p99 %.2f ms  errors %d  cores %.1f+%.1f %s",
			op.name, clients, st.QPS, st.P50, st.P99, st.Errors, st.ServerCores, st.ClientCores, st.FirstError)
		result.Runs = append(result.Runs, st)
	}
	return result
}

// randomKeys picks resultRows distinct keys.
func (s docSet) randomKeys(rng *rand.Rand) []int64 {
	keys := make([]int64, 0, resultRows)
	for len(keys) < resultRows {
		if key := rng.Int64N(s.rows); !slices.Contains(keys, key) {
			keys = append(keys, key)
		}
	}
	return keys
}

// randomRange picks resultRows consecutive keys inside one tenant.
func (s docSet) randomRange(rng *rand.Rand) (from, to int64) {
	tenant := rng.Int64N(max(1, s.rows/tenantRows))
	from = tenant*tenantRows + rng.Int64N(tenantRows-resultRows+1)
	return from, from + resultRows
}

// validateDocs compares answers with the generator, row by row.
func validateDocs(ctx context.Context, set docSet, store DocStore) error {
	oracle := newDocOracle(set)
	rng := rand.New(rand.NewPCG(3, 3))
	width := set.scoreWidth()
	compare := func(what string, got []Doc, err error, match func(Doc) bool) error {
		if errors.Is(err, ErrUnsupported) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
		if want := oracle.keys(match); !slices.Equal(sortedKeys(got), want) {
			return fmt.Errorf("%s: got %d rows, want %d", what, len(got), len(want))
		}
		for _, d := range got {
			if d != set.doc(d.Key, 0) {
				return fmt.Errorf("%s: row %d has the wrong contents", what, d.Key)
			}
		}
		return nil
	}
	for range 20 {
		key := rng.Int64N(set.rows)
		d, err := store.Get(ctx, key)
		if err := compare("point read", []Doc{d}, err, func(d Doc) bool { return d.Key == key }); err != nil {
			return err
		}
		keys := set.randomKeys(rng)
		docs, err := store.GetMany(ctx, keys)
		if err := compare("random keys", docs, err, func(d Doc) bool { return slices.Contains(keys, d.Key) }); err != nil {
			return err
		}
		from, to := set.randomRange(rng)
		docs, err = store.Scan(ctx, from, to)
		if err := compare("range", docs, err, func(d Doc) bool { return d.Key >= from && d.Key < to }); err != nil {
			return err
		}
		if !slices.IsSortedFunc(docs, func(a, b Doc) int { return int(a.Key - b.Key) }) {
			return errors.New("range: rows out of order")
		}
		category := int32(rng.Int64N(set.categories()))
		docs, err = store.ByCategory(ctx, category)
		if err := compare("index equality", docs, err, func(d Doc) bool { return d.Category == category }); err != nil {
			return err
		}
		low := rng.Int64N(scoreSpan - width*buckets)
		docs, err = store.ByScore(ctx, low, low+width)
		if err := compare("index range", docs, err, func(d Doc) bool { return d.Score >= low && d.Score < low+width }); err != nil {
			return err
		}
		bucket := rng.Int32N(buckets)
		docs, err = store.ByBucketScore(ctx, bucket, low, low+width*buckets)
		if err := compare("two predicates", docs, err, func(d Doc) bool {
			return d.Bucket == bucket && d.Score >= low && d.Score < low+width*buckets
		}); err != nil {
			return err
		}
	}
	return nil
}
