package main

import (
	"compress/gzip"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"unicode"

	"github.com/parquet-go/parquet-go"
)

const (
	sparseURL = "https://storage.googleapis.com/ann-challenge-sparse-vectors/csr/"
	wordsURL  = "https://huggingface.co/datasets/BeIR/nq/resolve/b7253e6c379163d024ddb1d6948152a91a2e3b46/"
	bm25K1    = 1.2
	bm25B     = 0.75
)

// csr holds sparse rows: row i is terms[start[i]:start[i+1]] with weights.
type csr struct {
	start   []int64
	terms   []uint32
	weights []float32
}

func (m *csr) rows() int { return len(m.start) - 1 }

func (m *csr) row(i int) ([]uint32, []float32) {
	from, to := m.start[i], m.start[i+1]
	return m.terms[from:to], m.weights[from:to]
}

// rankedSet is a corpus, its queries, and the exact scoring of both. BM25 is
// expressed as an inner product, so one exact scorer covers both workloads.
type rankedSet struct {
	docs, queries csr
	words         bool
	docText       []string
	queryText     []string
	// floor is the exact score of the worst row in each query's top k.
	floor []float32
}

func (s *rankedSet) row(i int) RankedRow {
	if s.words {
		return RankedRow{ID: int64(i), Text: s.docText[i]}
	}
	terms, weights := s.docs.row(i)
	return RankedRow{ID: int64(i), Terms: terms, Weights: weights}
}

func (s *rankedSet) query(i int) RankedRow {
	if s.words {
		return RankedRow{Text: s.queryText[i]}
	}
	terms, weights := s.queries.row(i)
	return RankedRow{Terms: terms, Weights: weights}
}

// score is the exact inner product of a query and a document.
func (s *rankedSet) score(query int, doc int64) float32 {
	queryTerms, queryWeights := s.queries.row(query)
	terms, weights := s.docs.row(int(doc))
	var sum float32
	for i, t := range terms {
		if at := slices.Index(queryTerms, t); at >= 0 {
			sum += weights[i] * queryWeights[at]
		}
	}
	return sum
}

// recall counts returned rows that score as well as the exact top k. Ties are
// common in BM25, so comparing ids would punish an equally good answer.
func (s *rankedSet) recall(query int, ids []int64) float64 {
	seen := map[int64]bool{}
	for _, id := range ids[:min(len(ids), topK)] {
		if s.score(query, id) >= s.floor[query]*(1-1e-4) {
			seen[id] = true
		}
	}
	return float64(len(seen)) / topK
}

func loadRanked(ctx context.Context, dir string, rows int, words bool) (*rankedSet, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	set, name, err := &rankedSet{words: words}, "sparse", error(nil)
	if words {
		name = "words"
		err = set.readWords(ctx, dir, rows)
	} else {
		err = set.readSparse(ctx, dir, rows)
	}
	if err != nil {
		return nil, err
	}
	path := filepath.Join(dir, fmt.Sprintf("floor-%s-v1-%d.f32", name, rows))
	set.floor = make([]float32, set.queries.rows())
	if f, err := os.Open(path); err == nil {
		defer f.Close()
		return set, binary.Read(f, binary.LittleEndian, set.floor)
	}
	logf("computing exact %s scores for %d rows", name, rows)
	if err := set.computeFloors(); err != nil {
		return nil, err
	}
	raw, err := binary.Append(nil, binary.LittleEndian, set.floor)
	if err != nil {
		return nil, err
	}
	return set, os.WriteFile(path, raw, 0o644)
}

// readSparse loads SPLADE vectors of MS MARCO passages, the data of the
// Big-ANN 2023 sparse track.
func (s *rankedSet) readSparse(ctx context.Context, dir string, rows int) error {
	file, available := "base_1M.csr.gz", 1_000_000
	if rows <= 100_000 {
		file, available = "base_small.csr.gz", 100_000
	}
	if rows > available {
		return fmt.Errorf("the dataset has %d rows", available)
	}
	var err error
	if s.docs, err = readCSR(ctx, dir, file, rows); err != nil {
		return err
	}
	s.queries, err = readCSR(ctx, dir, "queries.dev.csr.gz", queryCount)
	return err
}

// readCSR reads the first rows of a gzipped matrix: the row, column and entry
// counts, then row starts, column numbers and values.
func readCSR(ctx context.Context, dir, name string, rows int) (m csr, err error) {
	path, err := fetchAll(ctx, dir, sparseURL, name)
	if err != nil {
		return m, err
	}
	f, err := os.Open(path)
	if err != nil {
		return m, err
	}
	defer f.Close()
	in, err := gzip.NewReader(f)
	if err != nil {
		return m, err
	}
	var header [3]int64
	if err := binary.Read(in, binary.LittleEndian, &header); err != nil {
		return m, err
	}
	total, entries := header[0], header[2]
	if int64(rows) > total {
		return m, fmt.Errorf("%s has %d rows", name, total)
	}
	starts := make([]int64, total+1)
	if err := binary.Read(in, binary.LittleEndian, starts); err != nil {
		return m, err
	}
	m.start = starts[:rows+1]
	kept := m.start[rows]
	m.terms, m.weights = make([]uint32, kept), make([]float32, kept)
	if err := binary.Read(in, binary.LittleEndian, m.terms); err != nil {
		return m, err
	}
	if _, err := io.CopyN(io.Discard, in, 4*(entries-kept)); err != nil {
		return m, err
	}
	return m, binary.Read(in, binary.LittleEndian, m.weights)
}

// tokenize is the one definition of a word: a run of letters and digits, in
// lower case. Systems get its output, so they all index the same words.
func tokenize(text string) []string {
	return strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

type passage struct {
	Title string `parquet:"title"`
	Text  string `parquet:"text"`
}

func readPassages(ctx context.Context, dir, name string, rows int) ([]passage, error) {
	path, err := fetchAll(ctx, dir, wordsURL, name)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	in := parquet.NewGenericReader[passage](f)
	defer in.Close()
	passages := make([]passage, rows)
	for n := 0; n < rows; {
		got, err := in.Read(passages[n:])
		n += got
		if err != nil && n < rows {
			return nil, fmt.Errorf("%s: %d of %d rows: %w", name, n, rows, err)
		}
	}
	return passages, nil
}

// readWords loads Wikipedia passages and questions from the BEIR copy of
// Natural Questions and weighs their words by BM25.
func (s *rankedSet) readWords(ctx context.Context, dir string, rows int) error {
	passages, err := readPassages(ctx, dir, "corpus/corpus-00000-of-00001.parquet", rows)
	if err != nil {
		return err
	}
	questions, err := readPassages(ctx, dir, "queries/queries-00000-of-00001.parquet", queryCount)
	if err != nil {
		return err
	}
	vocabulary := map[string]uint32{}
	s.docs.start = []int64{0}
	lengths, holders := make([]float64, rows), []float64{}
	var words float64
	for i, p := range passages {
		tokens := tokenize(p.Title + " " + p.Text)
		s.docText = append(s.docText, strings.Join(tokens, " "))
		lengths[i] = float64(len(tokens))
		words += lengths[i]
		ids := make([]uint32, len(tokens))
		for j, t := range tokens {
			id, ok := vocabulary[t]
			if !ok {
				id = uint32(len(vocabulary))
				vocabulary[strings.Clone(t)] = id
				holders = append(holders, 0)
			}
			ids[j] = id
		}
		s.docs.addCounts(ids)
		terms, _ := s.docs.row(i)
		for _, t := range terms {
			holders[t]++
		}
	}
	average := words / float64(rows)
	for i := range rows {
		terms, weights := s.docs.row(i)
		norm := bm25K1 * (1 - bm25B + bm25B*lengths[i]/average)
		for j, t := range terms {
			count := float64(weights[j])
			idf := math.Log(1 + (float64(rows)-holders[t]+0.5)/(holders[t]+0.5))
			weights[j] = float32(idf * count * (bm25K1 + 1) / (count + norm))
		}
	}
	s.queries.start = []int64{0}
	for _, q := range questions {
		tokens := tokenize(q.Text)
		s.queryText = append(s.queryText, strings.Join(tokens, " "))
		var ids []uint32
		for _, t := range tokens {
			if id, ok := vocabulary[t]; ok {
				ids = append(ids, id)
			}
		}
		s.queries.addCounts(ids)
	}
	return nil
}

// addCounts appends a row holding how often each term occurs.
func (m *csr) addCounts(ids []uint32) {
	slices.Sort(ids)
	for i := 0; i < len(ids); {
		j := i
		for j < len(ids) && ids[j] == ids[i] {
			j++
		}
		m.terms = append(m.terms, ids[i])
		m.weights = append(m.weights, float32(j-i))
		i = j
	}
	m.start = append(m.start, int64(len(m.terms)))
}

// computeFloors scores every row that shares a term with each query.
func (s *rankedSet) computeFloors() error {
	columns := s.docs.byTerm()
	return parallel(s.queries.rows(), 8, runtime.NumCPU(), func(from, to int) error {
		scores := make([]float32, s.docs.rows())
		for q := from; q < to; q++ {
			clear(scores)
			terms, weights := s.queries.row(q)
			for i, t := range terms {
				if int(t)+1 >= len(columns.start) {
					continue
				}
				docs, docWeights := columns.row(int(t))
				for j, d := range docs {
					scores[d] += weights[i] * docWeights[j]
				}
			}
			var top nearest
			for d, score := range scores {
				if score > 0 {
					top.offer(int64(d), score)
				}
			}
			if len(top) < topK {
				return fmt.Errorf("query %d matches only %d rows", q, len(top))
			}
			s.floor[q] = top[0].score
		}
		return nil
	})
}

// byTerm transposes the matrix into posting lists.
func (m *csr) byTerm() csr {
	terms := int(slices.Max(m.terms)) + 1
	out := csr{make([]int64, terms+1), make([]uint32, len(m.terms)), make([]float32, len(m.terms))}
	for _, t := range m.terms {
		out.start[t+1]++
	}
	for t := range terms {
		out.start[t+1] += out.start[t]
	}
	next := slices.Clone(out.start)
	for d := range m.rows() {
		rowTerms, weights := m.row(d)
		for i, t := range rowTerms {
			out.terms[next[t]], out.weights[next[t]] = uint32(d), weights[i]
			next[t]++
		}
	}
	return out
}

// RankedResult is ranked search on a settled store.
type RankedResult struct {
	// Recall is the share of returned rows whose exact score belongs in the
	// top k.
	Recall float64 `json:"recall"`
	Runs   []Stats `json:"runs"`
}

func runRanked(ctx context.Context, c config, s *server, store RankedStore, set *rankedSet, r *Report) error {
	if err := store.CreateRanked(ctx, set.words); err != nil {
		return err
	}
	var err error
	r.Load, err = load(ctx, s, set.docs.rows(), 500, func(from, to int) error {
		rows := make([]RankedRow, 0, to-from)
		for i := from; i < to; i++ {
			rows = append(rows, set.row(i))
		}
		return store.PutRanked(ctx, rows)
	}, store.SettleRanked)
	if err != nil {
		return err
	}
	search := func(rng *rand.Rand) error {
		_, err := store.SearchRanked(ctx, set.query(rng.IntN(queryCount)), topK)
		return err
	}
	prime(c, s, search)
	result := &RankedResult{}
	var sum atomic.Int64
	err = parallel(queryCount, 1, 4, func(q, _ int) error {
		ids, err := store.SearchRanked(ctx, set.query(q), topK)
		sum.Add(int64(math.Round(1000 * set.recall(q, ids))))
		return err
	})
	if err != nil {
		return err
	}
	result.Recall = float64(sum.Load()) / 1000 / queryCount
	logf("recall %.4f", result.Recall)
	for _, clients := range c.vectorClients {
		st := closedLoop(clients, warmup, c.window, s.cpuTime, search)
		logf("%2d clients: %6.0f/s  p50 %.2f  p99 %.2f ms  errors %d  cores %.1f+%.1f %s",
			clients, st.QPS, st.P50, st.P99, st.Errors, st.ServerCores, st.ClientCores, st.FirstError)
		result.Runs = append(result.Runs, st)
	}
	r.Ranked = result
	return ctx.Err()
}
