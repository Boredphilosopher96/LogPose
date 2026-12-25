package main

import (
	"container/heap"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"unsafe"

	"gonum.org/v1/gonum/blas/blas32"
)

const (
	cohereURL  = "https://huggingface.co/datasets/YoKONCy/Cohere-1M-wikipedia-768d/resolve/25ad59fd88a30aec3370cbc4c46dcbfc1e19591f/"
	cohereRows = 1_000_000
	cohereDims = 768
	queryCount = 1000
	topK       = 10
)

// vectorCase is one filter with its exact answers.
type vectorCase struct {
	Name   string
	Filter *Filter
	Truth  [][]int64
}

// vectorSet is the first Rows rows of Cohere's Wikipedia embeddings plus two
// synthetic filter fields: Rank is a random permutation of the rows, and Near
// orders them by similarity to row 0, so a filter on it selects one region of
// the vector space that most queries are far from.
type vectorSet struct {
	Rows, Dims int
	base       []float32
	queries    []float32
	norms      []float32
	rank, near []int32
	Cases      []vectorCase
}

func (v *vectorSet) row(i int) VectorRow {
	return VectorRow{ID: int64(i), Vector: v.vector(i), Rank: v.rank[i], Near: v.near[i]}
}

func (v *vectorSet) vector(i int) []float32 { return v.base[i*v.Dims : (i+1)*v.Dims] }

func (v *vectorSet) query(i int) []float32 { return v.queries[i*v.Dims : (i+1)*v.Dims] }

// fetch downloads the first size bytes of url+name unless they are there.
func fetch(ctx context.Context, dir, url, name string, size int64) (string, error) {
	path := filepath.Join(dir, strings.ReplaceAll(name, "/", "-"))
	if st, err := os.Stat(path); err == nil && (size == whole || st.Size() >= size) {
		return path, nil
	}
	logf("downloading %s", name)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+name, nil)
	if err != nil {
		return "", err
	}
	if size != whole {
		req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", size-1))
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
		return "", fmt.Errorf("GET %s: %s", name, resp.Status)
	}
	tmp, err := os.Create(path + ".part")
	if err != nil {
		return "", err
	}
	defer tmp.Close()
	if size == whole {
		_, err = io.Copy(tmp, resp.Body)
	} else {
		_, err = io.CopyN(tmp, resp.Body, size)
	}
	if err != nil {
		return "", fmt.Errorf("GET %s: %w", name, err)
	}
	return path, os.Rename(tmp.Name(), path)
}

const whole = -1

func fetchAll(ctx context.Context, dir, url, name string) (string, error) {
	return fetch(ctx, dir, url, name, whole)
}

// mapFloats maps the first n little-endian float32 values of a file. The base
// vectors stay out of the client's heap this way.
func mapFloats(path string, n int) ([]float32, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := syscall.Mmap(int(f.Fd()), 0, n*4, syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return nil, err
	}
	return unsafe.Slice((*float32)(unsafe.Pointer(&raw[0])), n), nil
}

func loadVectors(ctx context.Context, dir string, rows int) (*vectorSet, error) {
	if rows > cohereRows {
		return nil, fmt.Errorf("the dataset has %d rows", cohereRows)
	}
	if rows < 1000*topK {
		return nil, fmt.Errorf("the 0.1%% filter needs at least %d rows", 1000*topK)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	basePath, err := fetch(ctx, dir, cohereURL, "cohere_train.f32", int64(rows)*cohereDims*4)
	if err != nil {
		return nil, err
	}
	queryPath, err := fetch(ctx, dir, cohereURL, "cohere_test.f32", queryCount*cohereDims*4)
	if err != nil {
		return nil, err
	}
	v := &vectorSet{Rows: rows, Dims: cohereDims}
	if v.base, err = mapFloats(basePath, rows*v.Dims); err != nil {
		return nil, err
	}
	if v.queries, err = mapFloats(queryPath, queryCount*v.Dims); err != nil {
		return nil, err
	}
	// The published vectors are not unit length, whatever their README says.
	v.norms = make([]float32, rows)
	for i := range v.norms {
		v.norms[i] = blas32.Nrm2(blas32.Vector{N: v.Dims, Inc: 1, Data: v.vector(i)})
	}
	v.addFilterFields()
	v.addCases()
	return v, v.loadTruth(filepath.Join(dir, fmt.Sprintf("truth-v2-%d.i64", rows)))
}

// similarity orders rows by cosine to q. It leaves out q's own length, which
// is the same for every row.
func (v *vectorSet) similarity(q []float32, i int) float32 {
	dot := blas32.Dot(blas32.Vector{N: v.Dims, Inc: 1, Data: q}, blas32.Vector{N: v.Dims, Inc: 1, Data: v.vector(i)})
	return dot / v.norms[i]
}

func (v *vectorSet) addFilterFields() {
	v.rank = make([]int32, v.Rows)
	for i, r := range rand.New(rand.NewPCG(42, 1)).Perm(v.Rows) {
		v.rank[i] = int32(r)
	}
	similarity := make([]float32, v.Rows)
	order := make([]int, v.Rows)
	for i := range order {
		order[i] = i
		similarity[i] = v.similarity(v.vector(0), i)
	}
	sort.SliceStable(order, func(a, b int) bool { return similarity[order[a]] > similarity[order[b]] })
	v.near = make([]int32, v.Rows)
	for place, i := range order {
		v.near[i] = int32(place)
	}
}

func (v *vectorSet) addCases() {
	v.Cases = []vectorCase{{Name: "unfiltered"}}
	add := func(field string, percent float64) {
		below := int32(float64(v.Rows) * percent / 100)
		v.Cases = append(v.Cases, vectorCase{
			Name:   fmt.Sprintf("%s %g%%", field, percent),
			Filter: &Filter{Field: field, Below: below},
		})
	}
	for _, percent := range []float64{0.1, 1, 10, 50, 99} {
		add("rank", percent)
	}
	add("near", 1)
	add("near", 10)
}

// loadTruth reads the exact answers from path, computing them the first time.
func (v *vectorSet) loadTruth(path string) error {
	flat := make([]int64, len(v.Cases)*queryCount*topK)
	if f, err := os.Open(path); err == nil {
		defer f.Close()
		if err := binary.Read(f, binary.LittleEndian, flat); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	} else {
		logf("computing exact answers for %d rows", v.Rows)
		v.computeTruth(flat)
		f, err := os.Create(path + ".part")
		if err != nil {
			return err
		}
		if err := binary.Write(f, binary.LittleEndian, flat); err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		if err := os.Rename(path+".part", path); err != nil {
			return err
		}
	}
	for c := range v.Cases {
		v.Cases[c].Truth = make([][]int64, queryCount)
		for q := range queryCount {
			at := (c*queryCount + q) * topK
			v.Cases[c].Truth[q] = flat[at : at+topK]
		}
	}
	return nil
}

func (v *vectorSet) computeTruth(flat []int64) {
	var next atomic.Int64
	var wg sync.WaitGroup
	for range runtime.NumCPU() {
		wg.Go(func() {
			for {
				q := int(next.Add(1)) - 1
				if q >= queryCount {
					return
				}
				tops := make([]nearest, len(v.Cases))
				query := v.query(q)
				for i := range v.Rows {
					score := v.similarity(query, i)
					for c := range v.Cases {
						if v.matches(i, v.Cases[c].Filter) {
							tops[c].offer(int64(i), score)
						}
					}
				}
				for c := range tops {
					copy(flat[(c*queryCount+q)*topK:], tops[c].ids())
				}
			}
		})
	}
	wg.Wait()
}

func (v *vectorSet) matches(i int, f *Filter) bool {
	switch {
	case f == nil:
		return true
	case f.Field == "rank":
		return v.rank[i] < f.Below
	default:
		return v.near[i] < f.Below
	}
}

type scored struct {
	id    int64
	score float32
}

// nearest keeps the topK best rows as a min-heap on score.
type nearest []scored

func (n nearest) Len() int           { return len(n) }
func (n nearest) Less(i, j int) bool { return n[i].score < n[j].score }
func (n nearest) Swap(i, j int)      { n[i], n[j] = n[j], n[i] }
func (n *nearest) Push(x any)        { *n = append(*n, x.(scored)) }
func (n *nearest) Pop() any {
	last := (*n)[len(*n)-1]
	*n = (*n)[:len(*n)-1]
	return last
}

func (n *nearest) offer(id int64, score float32) {
	if len(*n) < topK {
		heap.Push(n, scored{id, score})
	} else if score > (*n)[0].score {
		(*n)[0] = scored{id, score}
		heap.Fix(n, 0)
	}
}

func (n nearest) ids() []int64 {
	sorted := slices.Clone(n)
	slices.SortFunc(sorted, func(a, b scored) int {
		if a.score > b.score {
			return -1
		}
		return 1
	})
	ids := make([]int64, len(sorted))
	for i, s := range sorted {
		ids[i] = s.id
	}
	return ids
}

// hits counts returned rows that belong in the exact top k of query q. A row
// as similar as the last of them belongs too, because the data has duplicates.
func (v *vectorSet) hits(c, q int, got []int64) int {
	truth := v.Cases[c].Truth[q]
	floor := v.similarity(v.query(q), int(truth[topK-1]))
	n := 0
	for i, id := range got[:min(len(got), topK)] {
		if slices.Contains(got[:i], id) || int(id) >= v.Rows || !v.matches(int(id), v.Cases[c].Filter) {
			continue
		}
		if v.similarity(v.query(q), int(id)) >= floor {
			n++
		}
	}
	return n
}
