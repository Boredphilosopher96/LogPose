package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
)

func tinyValue(key int64, version uint64) int64 { return int64(mix(uint64(key) ^ mix(version))) }

func runTiny(ctx context.Context, c config, s *server, store TinyStore, r *Report) error {
	if err := store.CreateTiny(ctx); err != nil {
		return err
	}
	var err error
	r.Load, err = load(ctx, s, c.rows, tenantRows, func(from, to int) error {
		rows := make([]Tiny, 0, to-from)
		for k := int64(from); k < int64(to); k++ {
			rows = append(rows, Tiny{k, tinyValue(k, 0)})
		}
		return store.PutTiny(ctx, rows)
	}, store.SettleTiny)
	if err != nil {
		return err
	}
	rows := int64(c.rows)
	checkedRead := func(rng *rand.Rand) error {
		key := rng.Int64N(rows)
		value, err := store.GetTiny(ctx, key)
		if err == nil && value != tinyValue(key, 0) {
			err = errors.New("wrong value")
		}
		return err
	}
	if err := checkedRead(rand.New(rand.NewPCG(5, 5))); err != nil {
		return fmt.Errorf("wrong answer: %w", err)
	}
	var version atomic.Uint64
	write := func(rng *rand.Rand) error {
		key := rng.Int64N(rows)
		return store.PutTiny(ctx, []Tiny{{key, tinyValue(key, version.Add(1))}})
	}
	prime(c, s, checkedRead)
	r.Docs = append(r.Docs, measureDocs(c, s, docOp{"point read", checkedRead}))
	store.ReadYourWrites(true)
	r.Docs = append(r.Docs, measureDocs(c, s, docOp{"durable point write", write}))
	r.Docs = append(r.Docs, measureDocs(c, s, docOp{"50% read, 50% write", func(rng *rand.Rand) error {
		if rng.IntN(2) == 0 {
			return write(rng)
		}
		_, err := store.GetTiny(ctx, rng.Int64N(rows))
		return err
	}}))
	after := s.footprint(ctx)
	r.After = &after
	return nil
}
