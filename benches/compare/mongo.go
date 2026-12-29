package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// mongoDB drives MongoDB Community, which has no built-in vector index.
type mongoDB struct {
	durability Durability
	client     *mongo.Client
	docs       *mongo.Collection
}

type mongoDoc struct {
	Key      int64  `bson:"_id"`
	Category int32  `bson:"category"`
	Bucket   int32  `bson:"bucket"`
	Score    int64  `bson:"score"`
	Payload  string `bson:"payload"`
}

func (m *mongoDB) Open(ctx context.Context) error {
	opts := options.Client().ApplyURI("mongodb://127.0.0.1:27017").SetServerSelectionTimeout(2 * time.Second)
	if m.durability == Fsync {
		journal := true
		opts.SetWriteConcern(&writeconcern.WriteConcern{W: 1, Journal: &journal})
	}
	var err error
	m.client, err = mongo.Connect(opts)
	if err != nil {
		return err
	}
	m.docs = m.client.Database("yard").Collection("docs")
	return waitFor(ctx, time.Minute, func() error { return m.client.Ping(ctx, nil) })
}

func (m *mongoDB) Close() {
	if m.client != nil {
		_ = m.client.Disconnect(context.Background())
	}
}

func (m *mongoDB) Version(ctx context.Context) (string, error) {
	var info struct{ Version string }
	err := m.client.Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&info)
	return info.Version, err
}

// ReadYourWrites is a no-op: a standalone server always serves its own writes.
func (m *mongoDB) ReadYourWrites(bool) {}

func (m *mongoDB) CreateDocs(ctx context.Context) error {
	_, err := m.docs.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "category", Value: 1}}},
		{Keys: bson.D{{Key: "score", Value: 1}}},
		{Keys: bson.D{{Key: "bucket", Value: 1}, {Key: "score", Value: 1}}},
	})
	return err
}

func (m *mongoDB) PutDocs(ctx context.Context, rows []Doc) error {
	if len(rows) == 1 {
		_, err := m.docs.ReplaceOne(ctx, bson.D{{Key: "_id", Value: rows[0].Key}}, mongoDoc(rows[0]), options.Replace().SetUpsert(true))
		return err
	}
	writes := make([]mongo.WriteModel, len(rows))
	for i, d := range rows {
		writes[i] = mongo.NewReplaceOneModel().SetUpsert(true).
			SetFilter(bson.D{{Key: "_id", Value: d.Key}}).SetReplacement(mongoDoc(d))
	}
	_, err := m.docs.BulkWrite(ctx, writes, options.BulkWrite().SetOrdered(false))
	return err
}

func (m *mongoDB) SettleDocs(ctx context.Context) error {
	return m.client.Database("admin").RunCommand(ctx, bson.D{{Key: "fsync", Value: 1}}).Err()
}

func (m *mongoDB) find(ctx context.Context, filter bson.D, opts ...options.Lister[options.FindOptions]) ([]Doc, error) {
	cursor, err := m.docs.Find(ctx, filter, opts...)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	docs := make([]Doc, 0, resultRows)
	for cursor.Next(ctx) {
		d, err := decode(cursor.Current)
		if err != nil {
			return nil, err
		}
		docs = append(docs, d)
	}
	return docs, cursor.Err()
}

// decode reads fields straight from BSON. The driver's reflection-based
// decoder costs enough to make the client the bottleneck on 100-row answers.
func decode(raw bson.Raw) (d Doc, err error) {
	elements, err := raw.Elements()
	if err != nil {
		return d, err
	}
	for _, e := range elements {
		switch v := e.Value(); e.Key() {
		case "_id":
			d.Key = v.Int64()
		case "category":
			d.Category = v.Int32()
		case "bucket":
			d.Bucket = v.Int32()
		case "score":
			d.Score = v.Int64()
		case "payload":
			d.Payload = v.StringValue()
		}
	}
	return d, nil
}

func (m *mongoDB) Get(ctx context.Context, key int64) (Doc, error) {
	raw, err := m.docs.FindOne(ctx, bson.D{{Key: "_id", Value: key}}).Raw()
	if err != nil {
		return Doc{}, err
	}
	return decode(raw)
}

func (m *mongoDB) GetMany(ctx context.Context, keys []int64) ([]Doc, error) {
	return m.find(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: keys}}}}, allRows())
}

func between(from, to int64) bson.D {
	return bson.D{{Key: "$gte", Value: from}, {Key: "$lt", Value: to}}
}

// allRows avoids a second round trip: the default first batch has 101 rows.
func allRows() *options.FindOptionsBuilder { return options.Find().SetBatchSize(10 * resultRows) }

func (m *mongoDB) Scan(ctx context.Context, from, to int64) ([]Doc, error) {
	return m.find(ctx, bson.D{{Key: "_id", Value: between(from, to)}}, allRows().SetSort(bson.D{{Key: "_id", Value: 1}}))
}

func (m *mongoDB) ByCategory(ctx context.Context, category int32) ([]Doc, error) {
	return m.find(ctx, bson.D{{Key: "category", Value: category}}, allRows())
}

func (m *mongoDB) ByScore(ctx context.Context, from, to int64) ([]Doc, error) {
	return m.find(ctx, bson.D{{Key: "score", Value: between(from, to)}}, allRows())
}

func (m *mongoDB) ByBucketScore(ctx context.Context, bucket int32, from, to int64) ([]Doc, error) {
	return m.find(ctx, bson.D{{Key: "bucket", Value: bucket}, {Key: "score", Value: between(from, to)}}, allRows())
}

// only unwraps a point read.
func only(docs []Doc, err error) (Doc, error) {
	if err != nil {
		return Doc{}, err
	}
	if len(docs) != 1 {
		return Doc{}, fmt.Errorf("point read returned %d rows", len(docs))
	}
	return docs[0], nil
}

// waitFor retries try until it succeeds or the time is up.
func waitFor(ctx context.Context, limit time.Duration, try func() error) error {
	deadline := time.Now().Add(limit)
	for {
		err := try()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) || errors.Is(ctx.Err(), context.Canceled) {
			return err
		}
		time.Sleep(500 * time.Millisecond)
	}
}
