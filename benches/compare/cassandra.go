package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

// cassandra drives Apache Cassandra and ScyllaDB, which share the CQL protocol.
// They differ in their indexes: Cassandra has storage-attached indexes that
// serve equality, ranges, intersections and vectors; ScyllaDB's open source
// secondary indexes serve equality only.
type cassandra struct {
	server  *server
	scylla  bool
	session *gocql.Session
}

func (c *cassandra) Open(ctx context.Context) error {
	cluster := gocql.NewCluster("127.0.0.1")
	cluster.Consistency = gocql.One
	cluster.Timeout = 30 * time.Second
	cluster.ConnectTimeout = 10 * time.Second
	cluster.NumConns = 8
	// The driver holds back every write for 200 µs by default to batch system
	// calls, which would be charged to the server as latency.
	cluster.WriteCoalesceWaitTime = 0
	return waitFor(ctx, 4*time.Minute, func() (err error) {
		c.session, err = cluster.CreateSession()
		return err
	})
}

func (c *cassandra) Close() {
	if c.session != nil {
		c.session.Close()
	}
}

func (c *cassandra) Version(ctx context.Context) (version string, err error) {
	if c.scylla {
		return c.server.exec(ctx, "scylla", "--version")
	}
	err = c.session.Query("SELECT release_version FROM system.local").ScanContext(ctx, &version)
	return version, err
}

// ReadYourWrites is a no-op: one replica always serves its own writes.
func (c *cassandra) ReadYourWrites(bool) {}

func (c *cassandra) exec(ctx context.Context, statements ...string) error {
	for _, s := range statements {
		if err := c.session.Query(s).ExecContext(ctx); err != nil {
			return fmt.Errorf("%s: %w", s, err)
		}
	}
	return nil
}

func (c *cassandra) createKeyspace(ctx context.Context) error {
	s := "CREATE KEYSPACE IF NOT EXISTS yard WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}"
	if c.scylla {
		// Secondary indexes on tablets need a rack-aware multi-node layout.
		s += " AND tablets = {'enabled': false}"
	}
	return c.exec(ctx, s)
}

// CreateDocs turns compression off. LZ4 saves 5% on these rows, and Cassandra
// would unpack 16 KiB for most point reads.
func (c *cassandra) CreateDocs(ctx context.Context) error {
	if err := c.createKeyspace(ctx); err != nil {
		return err
	}
	compression := "{'enabled': false}"
	if c.scylla {
		compression = "{'sstable_compression': ''}"
	}
	err := c.exec(ctx, `CREATE TABLE yard.docs (tenant bigint, seq int, category int, bucket int,
		score bigint, payload text, PRIMARY KEY (tenant, seq)) WITH compression = `+compression)
	if err != nil {
		return err
	}
	if c.scylla {
		return c.exec(ctx, "CREATE INDEX docs_category ON yard.docs (category)")
	}
	return c.exec(ctx,
		"CREATE INDEX docs_category ON yard.docs (category) USING 'sai'",
		"CREATE INDEX docs_bucket ON yard.docs (bucket) USING 'sai'",
		"CREATE INDEX docs_score ON yard.docs (score) USING 'sai'")
}

const insertDoc = "INSERT INTO yard.docs (tenant, seq, category, bucket, score, payload) VALUES (?, ?, ?, ?, ?, ?)"

func docValues(d Doc) []any {
	return []any{d.Key / tenantRows, int32(d.Key % tenantRows), d.Category, d.Bucket, d.Score, d.Payload}
}

// PutDocs groups neighbors of one partition into unlogged batches, which cost
// one mutation, and stays under the 50 KiB batch limit.
func (c *cassandra) PutDocs(ctx context.Context, rows []Doc) error {
	if len(rows) == 1 {
		return c.session.Query(insertDoc, docValues(rows[0])...).ExecContext(ctx)
	}
	const perBatch = 32
	return fanOut(len(rows), perBatch, func(from, to int) error {
		batch := c.session.Batch(gocql.UnloggedBatch)
		for _, d := range rows[from:to] {
			batch.Query(insertDoc, docValues(d)...)
		}
		// Cassandra times out where LogPose answers 503: both mean slow down.
		for attempt := 0; ; attempt++ {
			err := batch.ExecContext(ctx)
			if err == nil || attempt == 100 || ctx.Err() != nil {
				return err
			}
			time.Sleep(200 * time.Millisecond)
		}
	})
}

// fanOut runs work on every batch of [0, n) at once.
func fanOut(n, batch int, work func(from, to int) error) error {
	errs := make([]error, (n+batch-1)/batch)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Go(func() { errs[i] = work(i*batch, min((i+1)*batch, n)) })
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (c *cassandra) settle(ctx context.Context, table string) error {
	if _, err := c.server.exec(ctx, "nodetool", "flush", "yard", table); err != nil {
		return err
	}
	_, err := c.server.exec(ctx, "nodetool", "compact", "yard", table)
	return err
}

func (c *cassandra) SettleDocs(ctx context.Context) error { return c.settle(ctx, "docs") }

func (c *cassandra) docs(ctx context.Context, where string, args ...any) ([]Doc, error) {
	iter := c.session.Query("SELECT tenant, seq, category, bucket, score, payload FROM yard.docs WHERE "+where, args...).IterContext(ctx)
	docs := make([]Doc, 0, resultRows)
	var tenant int64
	var seq int32
	var d Doc
	for iter.Scan(&tenant, &seq, &d.Category, &d.Bucket, &d.Score, &d.Payload) {
		d.Key = tenant*tenantRows + int64(seq)
		docs = append(docs, d)
	}
	return docs, iter.Close()
}

func (c *cassandra) Get(ctx context.Context, key int64) (Doc, error) {
	docs, err := c.docs(ctx, "tenant = ? AND seq = ?", key/tenantRows, int32(key%tenantRows))
	return only(docs, err)
}

// GetMany sends one query per key at once: rows of different partitions are
// cheaper to read that way than with IN.
func (c *cassandra) GetMany(ctx context.Context, keys []int64) ([]Doc, error) {
	docs := make([]Doc, len(keys))
	return docs, fanOut(len(keys), 1, func(i, _ int) (err error) {
		docs[i], err = c.Get(ctx, keys[i])
		return err
	})
}

func (c *cassandra) Scan(ctx context.Context, from, to int64) ([]Doc, error) {
	tenant := from / tenantRows
	return c.docs(ctx, "tenant = ? AND seq >= ? AND seq < ?", tenant, int32(from%tenantRows), int32(to-tenant*tenantRows))
}

func (c *cassandra) ByCategory(ctx context.Context, category int32) ([]Doc, error) {
	return c.docs(ctx, "category = ?", category)
}

func (c *cassandra) ByScore(ctx context.Context, from, to int64) ([]Doc, error) {
	if c.scylla {
		return nil, ErrUnsupported
	}
	return c.docs(ctx, "score >= ? AND score < ?", from, to)
}

func (c *cassandra) ByBucketScore(ctx context.Context, bucket int32, from, to int64) ([]Doc, error) {
	if c.scylla {
		return nil, ErrUnsupported
	}
	return c.docs(ctx, "bucket = ? AND score >= ? AND score < ?", bucket, from, to)
}

// cassandraVectors adds vector search, which only Cassandra has.
type cassandraVectors struct{ cassandra }

func (c *cassandraVectors) CreateVectors(ctx context.Context, dims int) error {
	if err := c.createKeyspace(ctx); err != nil {
		return err
	}
	return c.exec(ctx,
		fmt.Sprintf("CREATE TABLE yard.vectors (id bigint PRIMARY KEY, rank int, near int, embedding vector<float, %d>)", dims),
		fmt.Sprintf(`CREATE INDEX vectors_embedding ON yard.vectors (embedding) USING 'sai' WITH OPTIONS =
			{'similarity_function': 'cosine', 'maximum_node_connections': '%d', 'construction_beam_width': '%d'}`, hnswM, hnswBuild),
		"CREATE INDEX vectors_rank ON yard.vectors (rank) USING 'sai'",
		"CREATE INDEX vectors_near ON yard.vectors (near) USING 'sai'")
}

func (c *cassandraVectors) PutVectors(ctx context.Context, rows []VectorRow) error {
	const inFlight = 32
	return parallel(len(rows), 1, min(inFlight, len(rows)), func(i, _ int) error {
		r := rows[i]
		return c.session.Query("INSERT INTO yard.vectors (id, rank, near, embedding) VALUES (?, ?, ?, ?)",
			r.ID, r.Rank, r.Near, r.Vector).ExecContext(ctx)
	})
}

func (c *cassandraVectors) SettleVectors(ctx context.Context) error { return c.settle(ctx, "vectors") }

// Efforts are LIMIT values: Cassandra 5.0 has no beam width option and searches
// wider only when asked for more rows. The harness keeps the first k.
func (c *cassandraVectors) Efforts() []int { return []int{10, 16, 24, 40, 64, 100, 160, 250, 400, 640} }

func (c *cassandraVectors) Search(ctx context.Context, query []float32, k, effort int, filter *Filter) ([]int64, error) {
	where, args := "", []any{}
	if filter != nil {
		where, args = "WHERE "+filter.Field+" < ? ", append(args, filter.Below)
	}
	limit := max(k, effort)
	args = append(args, query, limit)
	iter := c.session.Query("SELECT id FROM yard.vectors "+where+"ORDER BY embedding ANN OF ? LIMIT ?", args...).IterContext(ctx)
	ids := make([]int64, 0, limit)
	for id := int64(0); iter.Scan(&id); {
		ids = append(ids, id)
	}
	return ids[:min(k, len(ids))], iter.Close()
}

func (c *cassandra) CreateTiny(ctx context.Context) error {
	if err := c.createKeyspace(ctx); err != nil {
		return err
	}
	return c.exec(ctx, "CREATE TABLE yard.tiny (tenant bigint, seq int, value bigint, PRIMARY KEY (tenant, seq))")
}

func (c *cassandra) PutTiny(ctx context.Context, rows []Tiny) error {
	const insert = "INSERT INTO yard.tiny (tenant, seq, value) VALUES (?, ?, ?)"
	if r := rows[0]; len(rows) == 1 {
		return c.session.Query(insert, r.Key/tenantRows, int32(r.Key%tenantRows), r.Value).ExecContext(ctx)
	}
	const perBatch = 500
	return fanOut(len(rows), perBatch, func(from, to int) error {
		batch := c.session.Batch(gocql.UnloggedBatch)
		for _, r := range rows[from:to] {
			batch.Query(insert, r.Key/tenantRows, int32(r.Key%tenantRows), r.Value)
		}
		return batch.ExecContext(ctx)
	})
}

func (c *cassandra) SettleTiny(ctx context.Context) error { return c.settle(ctx, "tiny") }

func (c *cassandra) GetTiny(ctx context.Context, key int64) (value int64, err error) {
	err = c.session.Query("SELECT value FROM yard.tiny WHERE tenant = ? AND seq = ?",
		key/tenantRows, int32(key%tenantRows)).ScanContext(ctx, &value)
	return value, err
}
