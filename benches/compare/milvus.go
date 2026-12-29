package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"sync/atomic"
	"time"

	"github.com/milvus-io/milvus/client/v2/column"
	"github.com/milvus-io/milvus/client/v2/entity"
	"github.com/milvus-io/milvus/client/v2/index"
	"github.com/milvus-io/milvus/client/v2/milvusclient"
)

// milvus drives Milvus standalone.
type milvus struct {
	indexType string // vector index: HNSW, HNSW_SQ or IVF_RABITQ
	client    *milvusclient.Client
	fresh     atomic.Bool
}

func (m *milvus) Open(ctx context.Context) error {
	err := waitFor(ctx, 4*time.Minute, func() error {
		resp, err := http.Get("http://127.0.0.1:9091/healthz")
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("healthz: %s", resp.Status)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return waitFor(ctx, time.Minute, func() (err error) {
		m.client, err = milvusclient.New(ctx, &milvusclient.ClientConfig{Address: "127.0.0.1:19530"})
		return err
	})
}

func (m *milvus) Close() {
	if m.client != nil {
		_ = m.client.Close(context.Background())
	}
}

func (m *milvus) Version(ctx context.Context) (string, error) {
	return m.client.GetServerVersion(ctx, milvusclient.NewGetServerVersionOption())
}

func (m *milvus) ReadYourWrites(on bool) { m.fresh.Store(on) }

// consistency is Bounded, Milvus's default, unless reads must see every
// acknowledged write from any client, which only Strong promises.
func (m *milvus) consistency() entity.ConsistencyLevel {
	if m.fresh.Load() {
		return entity.ClStrong
	}
	return entity.ClBounded
}

func int64Field(name string) *entity.Field {
	return entity.NewField().WithName(name).WithDataType(entity.FieldTypeInt64)
}

func int32Field(name string) *entity.Field {
	return entity.NewField().WithName(name).WithDataType(entity.FieldTypeInt32)
}

func (m *milvus) create(ctx context.Context, name string, schema *entity.Schema, indexes map[string]index.Index) error {
	options := []milvusclient.CreateIndexOption{}
	for field, idx := range indexes {
		options = append(options, milvusclient.NewCreateIndexOption(name, field, idx))
	}
	err := m.client.CreateCollection(ctx, milvusclient.NewCreateCollectionOption(name, schema).
		WithShardNum(1).WithIndexOptions(options...))
	if err != nil {
		return err
	}
	load, err := m.client.LoadCollection(ctx, milvusclient.NewLoadCollectionOption(name))
	if err != nil {
		return err
	}
	return load.Await(ctx)
}

// CreateDocs adds a two-dimensional vector nobody searches: Milvus rejects
// collections without one.
func (m *milvus) CreateDocs(ctx context.Context) error {
	schema := entity.NewSchema().
		WithField(int64Field("key").WithIsPrimaryKey(true)).
		WithField(int32Field("category")).
		WithField(int32Field("bucket")).
		WithField(int64Field("score")).
		WithField(entity.NewField().WithName("payload").WithDataType(entity.FieldTypeVarChar).WithMaxLength(2 * payloadBytes)).
		WithField(entity.NewField().WithName("unused").WithDataType(entity.FieldTypeFloatVector).WithDim(2))
	return m.create(ctx, "docs", schema, map[string]index.Index{
		"unused":   index.NewFlatIndex(entity.L2),
		"category": index.NewInvertedIndex(),
		"bucket":   index.NewBitmapIndex(),
		"score":    index.NewSortedIndex(),
	})
}

func (m *milvus) PutDocs(ctx context.Context, rows []Doc) error {
	n := len(rows)
	keys, scores := make([]int64, n), make([]int64, n)
	categories, bucketIDs := make([]int32, n), make([]int32, n)
	payloads, unused := make([]string, n), make([][]float32, n)
	for i, d := range rows {
		keys[i], scores[i], categories[i], bucketIDs[i], payloads[i] = d.Key, d.Score, d.Category, d.Bucket, d.Payload
		unused[i] = []float32{0, 0}
	}
	_, err := m.client.Upsert(ctx, milvusclient.NewColumnBasedInsertOption("docs").
		WithInt64Column("key", keys).WithInt32Column("category", categories).WithInt32Column("bucket", bucketIDs).
		WithInt64Column("score", scores).WithVarcharColumn("payload", payloads).WithFloatVectorColumn("unused", 2, unused))
	return err
}

func (m *milvus) SettleDocs(ctx context.Context) error {
	return m.settle(ctx, "docs", "unused", "category", "bucket", "score")
}

// settle flushes, compacts, and waits until every row is indexed and loaded.
func (m *milvus) settle(ctx context.Context, name string, indexes ...string) error {
	flush, err := m.client.Flush(ctx, milvusclient.NewFlushOption(name))
	if err != nil {
		return err
	}
	if err := flush.Await(ctx); err != nil {
		return err
	}
	if err := m.awaitIndexes(ctx, name, indexes); err != nil {
		return err
	}
	id, err := m.client.Compact(ctx, milvusclient.NewCompactOption(name))
	if err != nil {
		return err
	}
	for {
		state, err := m.client.GetCompactionState(ctx, milvusclient.NewGetCompactionStateOption(id))
		if err != nil {
			return err
		}
		if state == entity.CompactionStateCompleted {
			break
		}
		time.Sleep(time.Second)
	}
	if err := m.awaitIndexes(ctx, name, indexes); err != nil {
		return err
	}
	load, err := m.client.RefreshLoad(ctx, milvusclient.NewRefreshLoadOption(name))
	if err != nil {
		return err
	}
	return load.Await(ctx)
}

// awaitIndexes returns once no rows have been pending for a few polls in a row,
// because a compaction briefly hides the segments it is about to replace.
func (m *milvus) awaitIndexes(ctx context.Context, name string, indexes []string) error {
	for quiet := 0; quiet < 10; {
		pending := int64(0)
		for _, idx := range indexes {
			d, err := m.client.DescribeIndex(ctx, milvusclient.NewDescribeIndexOption(name, idx))
			if err != nil {
				return err
			}
			pending += d.PendingIndexRows
		}
		if pending == 0 {
			quiet++
		} else {
			quiet = 0
		}
		time.Sleep(200 * time.Millisecond)
	}
	return nil
}

func (m *milvus) docs(ctx context.Context, filter string) ([]Doc, error) {
	rs, err := m.client.Query(ctx, milvusclient.NewQueryOption("docs").WithFilter(filter).
		WithConsistencyLevel(m.consistency()).
		WithOutputFields("key", "category", "bucket", "score", "payload"))
	if err != nil {
		return nil, err
	}
	keys, ok1 := rs.GetColumn("key").(*column.ColumnInt64)
	categories, ok2 := rs.GetColumn("category").(*column.ColumnInt32)
	bucketIDs, ok3 := rs.GetColumn("bucket").(*column.ColumnInt32)
	scores, ok4 := rs.GetColumn("score").(*column.ColumnInt64)
	payloads, ok5 := rs.GetColumn("payload").(*column.ColumnVarChar)
	if !(ok1 && ok2 && ok3 && ok4 && ok5) {
		return nil, fmt.Errorf("unexpected columns for %q", filter)
	}
	docs := make([]Doc, keys.Len())
	for i := range docs {
		docs[i] = Doc{keys.Data()[i], categories.Data()[i], bucketIDs.Data()[i], scores.Data()[i], payloads.Data()[i]}
	}
	return docs, nil
}

func (m *milvus) Get(ctx context.Context, key int64) (Doc, error) {
	return only(m.docs(ctx, fmt.Sprintf("key == %d", key)))
}

func (m *milvus) GetMany(ctx context.Context, keys []int64) ([]Doc, error) {
	list, err := json.Marshal(keys)
	if err != nil {
		return nil, err
	}
	return m.docs(ctx, fmt.Sprintf("key in %s", list))
}

func (m *milvus) Scan(ctx context.Context, from, to int64) ([]Doc, error) {
	docs, err := m.docs(ctx, fmt.Sprintf("key >= %d and key < %d", from, to))
	sort.Slice(docs, func(i, j int) bool { return docs[i].Key < docs[j].Key })
	return docs, err
}

func (m *milvus) ByCategory(ctx context.Context, category int32) ([]Doc, error) {
	return m.docs(ctx, fmt.Sprintf("category == %d", category))
}

func (m *milvus) ByScore(ctx context.Context, from, to int64) ([]Doc, error) {
	return m.docs(ctx, fmt.Sprintf("score >= %d and score < %d", from, to))
}

func (m *milvus) ByBucketScore(ctx context.Context, bucket int32, from, to int64) ([]Doc, error) {
	return m.docs(ctx, fmt.Sprintf("bucket == %d and score >= %d and score < %d", bucket, from, to))
}

func (m *milvus) vectorIndex() index.Index {
	switch m.indexType {
	case "HNSW_SQ":
		return index.NewGenericIndex("embedding", map[string]string{
			"index_type": "HNSW_SQ", "metric_type": "COSINE",
			"M": fmt.Sprint(hnswM), "efConstruction": fmt.Sprint(hnswBuild),
			"sq_type": "SQ8", "refine": "true", "refine_type": "FP32",
		})
	case "IVF_RABITQ":
		return index.NewGenericIndex("embedding", map[string]string{
			"index_type": "IVF_RABITQ", "metric_type": "COSINE",
			"nlist": "1024", "refine": "true", "refine_type": "SQ8",
		})
	default:
		return index.NewHNSWIndex(entity.COSINE, hnswM, hnswBuild)
	}
}

func (m *milvus) CreateVectors(ctx context.Context, dims int) error {
	schema := entity.NewSchema().
		WithField(int64Field("id").WithIsPrimaryKey(true)).
		WithField(int32Field("rank")).
		WithField(int32Field("near")).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(int64(dims)))
	return m.create(ctx, "vectors", schema, map[string]index.Index{
		"embedding": m.vectorIndex(),
		"rank":      index.NewSortedIndex(),
		"near":      index.NewSortedIndex(),
	})
}

func (m *milvus) PutVectors(ctx context.Context, rows []VectorRow) error {
	n := len(rows)
	ids, ranks, nears, vectors := make([]int64, n), make([]int32, n), make([]int32, n), make([][]float32, n)
	for i, r := range rows {
		ids[i], ranks[i], nears[i], vectors[i] = r.ID, r.Rank, r.Near, r.Vector
	}
	_, err := m.client.Upsert(ctx, milvusclient.NewColumnBasedInsertOption("vectors").
		WithInt64Column("id", ids).WithInt32Column("rank", ranks).WithInt32Column("near", nears).
		WithFloatVectorColumn("embedding", len(vectors[0]), vectors))
	return err
}

func (m *milvus) SettleVectors(ctx context.Context) error {
	return m.settle(ctx, "vectors", "embedding", "rank", "near")
}

// Efforts are ef for the graph indexes and nprobe for IVF.
func (m *milvus) Efforts() []int {
	if m.indexType == "IVF_RABITQ" {
		return []int{8, 16, 32, 64, 128, 256, 512, 1024}
	}
	return []int{10, 16, 24, 40, 64, 100, 160, 250, 400}
}

func (m *milvus) Search(ctx context.Context, query []float32, k, effort int, filter *Filter) ([]int64, error) {
	params := index.NewCustomAnnParam()
	switch m.indexType {
	case "IVF_RABITQ":
		params.WithExtraParam("nprobe", effort)
		params.WithExtraParam("refine_k", 4)
	case "HNSW_SQ":
		params.WithExtraParam("ef", effort)
		params.WithExtraParam("refine_k", 4)
	default:
		params.WithExtraParam("ef", effort)
	}
	option := milvusclient.NewSearchOption("vectors", k, []entity.Vector{entity.FloatVector(query)}).
		WithANNSField("embedding").WithConsistencyLevel(m.consistency()).WithAnnParam(params)
	if filter != nil {
		option = option.WithFilter(fmt.Sprintf("%s < %d", filter.Field, filter.Below))
	}
	return m.search(ctx, option)
}

func (m *milvus) search(ctx context.Context, option milvusclient.SearchOption) ([]int64, error) {
	sets, err := m.client.Search(ctx, option)
	if err != nil {
		return nil, err
	}
	if sets[0].Err != nil {
		return nil, sets[0].Err
	}
	ids, ok := sets[0].IDs.(*column.ColumnInt64)
	if !ok {
		return nil, fmt.Errorf("unexpected id type %T", sets[0].IDs)
	}
	return ids.Data(), nil
}

// CreateRanked indexes words through Milvus's own BM25 function, with a
// tokenizer that only splits on the spaces the harness put there.
func (m *milvus) CreateRanked(ctx context.Context, words bool) error {
	sparse := entity.NewField().WithName("terms").WithDataType(entity.FieldTypeSparseVector)
	schema := entity.NewSchema().WithField(int64Field("id").WithIsPrimaryKey(true)).WithField(sparse)
	// The fastest exact algorithm for each: MaxScore prunes well for words, but on
	// SPLADE's many small weights it is five times slower than reading every posting.
	params := map[string]string{
		"index_type": "SPARSE_INVERTED_INDEX", "metric_type": "IP", "inverted_index_algo": "TAAT_NAIVE",
	}
	if words {
		schema.WithField(entity.NewField().WithName("text").WithDataType(entity.FieldTypeVarChar).WithMaxLength(65535).
			WithEnableAnalyzer(true).WithAnalyzerParams(map[string]any{"tokenizer": "whitespace"}))
		schema.WithFunction(entity.NewFunction().WithName("bm25").WithType(entity.FunctionTypeBM25).
			WithInputFields("text").WithOutputFields("terms"))
		params["metric_type"], params["inverted_index_algo"] = "BM25", "DAAT_MAXSCORE"
		params["bm25_k1"], params["bm25_b"] = fmt.Sprint(bm25K1), fmt.Sprint(bm25B)
	}
	return m.create(ctx, "ranked", schema, map[string]index.Index{"terms": index.NewGenericIndex("terms", params)})
}

func (m *milvus) PutRanked(ctx context.Context, rows []RankedRow) error {
	ids := make([]int64, len(rows))
	texts := make([]string, len(rows))
	vectors := make([]entity.SparseEmbedding, len(rows))
	for i, r := range rows {
		ids[i], texts[i] = r.ID, r.Text
		if r.Terms != nil {
			var err error
			if vectors[i], err = entity.NewSliceSparseEmbedding(r.Terms, r.Weights); err != nil {
				return err
			}
		}
	}
	option := milvusclient.NewColumnBasedInsertOption("ranked").WithInt64Column("id", ids)
	if rows[0].Terms != nil {
		option = option.WithColumns(column.NewColumnSparseVectors("terms", vectors))
	} else {
		option = option.WithVarcharColumn("text", texts)
	}
	_, err := m.client.Upsert(ctx, option)
	return err
}

func (m *milvus) SettleRanked(ctx context.Context) error { return m.settle(ctx, "ranked", "terms") }

func (m *milvus) SearchRanked(ctx context.Context, query RankedRow, k int) ([]int64, error) {
	var target entity.Vector = entity.Text(query.Text)
	if query.Terms != nil {
		sparse, err := entity.NewSliceSparseEmbedding(query.Terms, query.Weights)
		if err != nil {
			return nil, err
		}
		target = sparse
	}
	return m.search(ctx, milvusclient.NewSearchOption("ranked", k, []entity.Vector{target}).
		WithANNSField("terms").WithConsistencyLevel(m.consistency()))
}
