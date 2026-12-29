package main

import (
	"context"
	"errors"
)

// ErrUnsupported marks an operation a system has no indexed way to answer.
// The report shows it as "n/a" instead of timing a full scan.
var ErrUnsupported = errors.New("unsupported")

// Durability is the promise behind a write acknowledgement.
type Durability string

const (
	// Fsync: the write is on stable storage before it is acknowledged.
	Fsync Durability = "fsync"
	// VendorDefault: whatever the system ships with.
	VendorDefault Durability = "default"
)

// Doc is one row of the document workload.
type Doc struct {
	Key      int64 // primary key, also the scan order
	Category int32 // high-cardinality equality index, about 100 rows per value
	Bucket   int32 // low-cardinality field, 10 values
	Score    int64 // uniform in [0, scoreSpan), range index
	Payload  string
}

// Filter restricts a vector search to rows whose Field is below Below.
type Filter struct {
	Field string // "rank" (independent of the vectors) or "near" (correlated)
	Below int32
}

// VectorRow is one row of the vector workload.
type VectorRow struct {
	ID         int64
	Vector     []float32
	Rank, Near int32
}

// Adapter drives one database. Every method must be safe for concurrent use
// once Open and the matching Create call have returned.
//
// To add a system, implement Adapter and register it in systems (server.go).
type Adapter interface {
	Open(ctx context.Context) error
	Close()
	// Version is reported by the running server.
	Version(ctx context.Context) (string, error)
	// ReadYourWrites makes later reads see every write acknowledged before
	// them. Off, a system may use a cheaper, staler mode if it has one.
	ReadYourWrites(on bool)
}

// DocStore is the document (NoSQL) side of a system.
type DocStore interface {
	Adapter
	CreateDocs(ctx context.Context) error
	// PutDocs upserts rows and returns when all of them are acknowledged.
	PutDocs(ctx context.Context, rows []Doc) error
	// SettleDocs brings storage and indexes to their steady state after a load.
	SettleDocs(ctx context.Context) error
	Get(ctx context.Context, key int64) (Doc, error)
	// GetMany returns the rows of distinct keys, in any order, the way the
	// system's documentation says to ask for many at once.
	GetMany(ctx context.Context, keys []int64) ([]Doc, error)
	// Scan returns the rows with from <= Key < to in key order. The range
	// never crosses a multiple of tenantRows.
	Scan(ctx context.Context, from, to int64) ([]Doc, error)
	ByCategory(ctx context.Context, category int32) ([]Doc, error)
	ByScore(ctx context.Context, from, to int64) ([]Doc, error)
	ByBucketScore(ctx context.Context, bucket int32, from, to int64) ([]Doc, error)
}

// VectorStore is the vector search side of a system.
type VectorStore interface {
	Adapter
	CreateVectors(ctx context.Context, dims int) error
	PutVectors(ctx context.Context, rows []VectorRow) error
	SettleVectors(ctx context.Context) error
	// Efforts lists the recall knob settings to sweep, cheapest first.
	Efforts() []int
	// Search returns the ids of the k nearest rows by cosine similarity.
	Search(ctx context.Context, query []float32, k, effort int, filter *Filter) ([]int64, error)
}

// Tiny is a row with a key and eight bytes of data. At this size a store's
// bookkeeping per row decides how many rows fit on a node.
type Tiny struct{ Key, Value int64 }

// TinyStore holds very many tiny rows.
type TinyStore interface {
	Adapter
	CreateTiny(ctx context.Context) error
	PutTiny(ctx context.Context, rows []Tiny) error
	SettleTiny(ctx context.Context) error
	GetTiny(ctx context.Context, key int64) (int64, error)
}

// RankedRow is one row of the word or sparse-vector workload. The word
// workload sets Text, and the sparse one sets Terms and Weights.
type RankedRow struct {
	ID      int64
	Text    string // lowercase words separated by single spaces
	Terms   []uint32
	Weights []float32
}

// RankedStore is ranked search over words (BM25) or sparse vectors (inner
// product). A query is a RankedRow without an ID.
type RankedStore interface {
	Adapter
	CreateRanked(ctx context.Context, words bool) error
	PutRanked(ctx context.Context, rows []RankedRow) error
	SettleRanked(ctx context.Context) error
	SearchRanked(ctx context.Context, query RankedRow, k int) ([]int64, error)
}
