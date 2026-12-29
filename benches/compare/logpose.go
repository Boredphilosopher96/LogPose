package main

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/bytedance/sonic"
	"github.com/valyala/fasthttp"
)

// logPose drives LogPose over HTTP. It has one mode: a write is on disk, and
// visible to every later read, when its reply arrives.
//
// Go's own HTTP client and JSON decoder use more CPU per request than the
// server does, so this uses faster ones to keep the client from being the limit.
type logPose struct{ client *fasthttp.HostClient }

func (l *logPose) Open(ctx context.Context) error {
	l.client = &fasthttp.HostClient{
		Addr: "127.0.0.1:7700", MaxConns: 512, ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second,
	}
	return waitFor(ctx, time.Minute, func() error { return l.call(ctx, http.MethodGet, "/health", nil, nil) })
}

func (l *logPose) Close() { l.client.CloseIdleConnections() }

// Version names the binary by date, as there are no releases yet.
func (l *logPose) Version(context.Context) (string, error) {
	path, err := logPoseBinary()
	if err != nil {
		return "", err
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	return info.ModTime().UTC().Format("2006-01-02T15:04Z"), nil
}

func (l *logPose) ReadYourWrites(bool) {}

func logPoseBinary() (string, error) {
	path := os.Getenv("LOGPOSE_BIN")
	if path == "" {
		return "", errors.New("set LOGPOSE_BIN to the logpose server binary")
	}
	return filepath.Abs(path)
}

func logPoseArgs(d Durability, memoryMB int, _ string) ([]string, []string, error) {
	if d == VendorDefault {
		return nil, nil, errors.New("logpose always syncs: it has no other durability to measure")
	}
	path, err := logPoseBinary()
	if err != nil {
		return nil, nil, err
	}
	// Docker blocks io_uring by default.
	return []string{"--security-opt", "seccomp=unconfined", "-v", path + ":/logpose:ro"},
		[]string{"/logpose", "--dir", "/data", "--memory", fmt.Sprint(memoryMB * 4 / 10)}, nil
}

func (l *logPose) call(ctx context.Context, method, path string, body, reply any) error {
	req, resp := fasthttp.AcquireRequest(), fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	req.Header.SetMethod(method)
	req.SetRequestURI("http://" + l.client.Addr + path)
	if body != nil {
		raw, err := sonic.Marshal(body)
		if err != nil {
			return err
		}
		req.SetBodyRaw(raw)
	}
	for {
		if err := l.client.Do(req, resp); err != nil {
			return err
		}
		switch code := resp.StatusCode(); {
		case code == fasthttp.StatusServiceUnavailable:
			// Writes outran flushes. The wait counts as latency.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Millisecond):
			}
		case code >= 300:
			return fmt.Errorf("%s: %s", path, resp.Body())
		case reply == nil:
			return nil
		default:
			return sonic.Unmarshal(resp.Body(), reply)
		}
	}
}

type object map[string]any

func (l *logPose) create(ctx context.Context, name string, key string, fields ...object) error {
	return l.call(ctx, http.MethodPut, "/v1/collections/"+name, object{"key": []string{key}, "fields": fields}, nil)
}

func put[R any](ctx context.Context, l *logPose, name string, rows []R) error {
	return l.call(ctx, http.MethodPost, "/v1/collections/"+name+"/write", map[string][]R{"put": rows}, nil)
}

func query[R any](ctx context.Context, l *logPose, name string, request object) ([]R, error) {
	var reply struct {
		Rows []struct {
			Row R `json:"row"`
		} `json:"rows"`
	}
	if err := l.call(ctx, http.MethodPost, "/v1/collections/"+name+"/query", request, &reply); err != nil {
		return nil, err
	}
	rows := make([]R, len(reply.Rows))
	for i, r := range reply.Rows {
		rows[i] = r.Row
	}
	return rows, nil
}

func get[R any](ctx context.Context, l *logPose, name string, key int64) (R, error) {
	var reply struct {
		Row R `json:"row"`
	}
	err := l.call(ctx, http.MethodPost, "/v1/collections/"+name+"/get", object{"key": key}, &reply)
	return reply.Row, err
}

func compare(field, op string, value any) object {
	return object{"field": field, "op": op, "value": value}
}

type logPoseDoc struct {
	Key      int64  `json:"key"`
	Category int32  `json:"category"`
	Bucket   int32  `json:"bucket"`
	Score    int64  `json:"score"`
	Payload  string `json:"payload"`
}

func (l *logPose) CreateDocs(ctx context.Context) error {
	return l.create(ctx, "docs", "key", object{"name": "key", "type": "int"},
		object{"name": "category", "type": "int"}, object{"name": "bucket", "type": "int"},
		object{"name": "score", "type": "int"}, object{"name": "payload", "type": "string", "index": "none"})
}

func (l *logPose) PutDocs(ctx context.Context, rows []Doc) error {
	out := make([]logPoseDoc, len(rows))
	for i, d := range rows {
		out[i] = logPoseDoc(d)
	}
	return put(ctx, l, "docs", out)
}

// SettleDocs has nothing to ask for: flushes and merges run by themselves.
func (l *logPose) SettleDocs(ctx context.Context) error { return l.settle(ctx, "docs") }

// settle waits until flushes and merges have stopped changing the units.
func (l *logPose) settle(ctx context.Context, name string) error {
	last, quiet := int64(-1), 0
	for quiet < 10 {
		var reply struct {
			Stats struct{ Units int64 }
		}
		if err := l.call(ctx, http.MethodGet, "/v1/collections/"+name, nil, &reply); err != nil {
			return err
		}
		if quiet++; reply.Stats.Units != last {
			last, quiet = reply.Stats.Units, 0
		}
		time.Sleep(200 * time.Millisecond)
	}
	return nil
}

func (l *logPose) docs(ctx context.Context, order string, filters ...object) ([]Doc, error) {
	request := object{"filter": object{"and": filters}, "limit": 10 * resultRows}
	if order != "" {
		request["order"] = order
	}
	found, err := query[logPoseDoc](ctx, l, "docs", request)
	docs := make([]Doc, len(found))
	for i, d := range found {
		docs[i] = Doc(d)
	}
	return docs, err
}

func (l *logPose) Get(ctx context.Context, key int64) (Doc, error) {
	d, err := get[logPoseDoc](ctx, l, "docs", key)
	return Doc(d), err
}

func (l *logPose) GetMany(ctx context.Context, keys []int64) ([]Doc, error) {
	return l.docs(ctx, "", compare("key", "in", keys))
}

func (l *logPose) Scan(ctx context.Context, from, to int64) ([]Doc, error) {
	return l.docs(ctx, "key", compare("key", ">=", from), compare("key", "<", to))
}

func (l *logPose) ByCategory(ctx context.Context, category int32) ([]Doc, error) {
	return l.docs(ctx, "", compare("category", "=", category))
}

func (l *logPose) ByScore(ctx context.Context, from, to int64) ([]Doc, error) {
	return l.docs(ctx, "", compare("score", ">=", from), compare("score", "<", to))
}

func (l *logPose) ByBucketScore(ctx context.Context, bucket int32, from, to int64) ([]Doc, error) {
	return l.docs(ctx, "", compare("bucket", "=", bucket), compare("score", ">=", from), compare("score", "<", to))
}

type logPoseTiny struct {
	Key   int64 `json:"key"`
	Value int64 `json:"value"`
}

func (l *logPose) CreateTiny(ctx context.Context) error {
	return l.create(ctx, "tiny", "key", object{"name": "key", "type": "int"},
		object{"name": "value", "type": "int", "index": "none"})
}

func (l *logPose) PutTiny(ctx context.Context, rows []Tiny) error {
	out := make([]logPoseTiny, len(rows))
	for i, r := range rows {
		out[i] = logPoseTiny(r)
	}
	return put(ctx, l, "tiny", out)
}

func (l *logPose) SettleTiny(ctx context.Context) error { return l.settle(ctx, "tiny") }

func (l *logPose) GetTiny(ctx context.Context, key int64) (int64, error) {
	r, err := get[logPoseTiny](ctx, l, "tiny", key)
	return r.Value, err
}

type logPoseID struct {
	ID int64 `json:"id"`
}

// nearestIDs runs a ranked query and returns the ids, best first.
func (l *logPose) nearestIDs(ctx context.Context, name string, request object) ([]int64, error) {
	request["fields"] = []string{"id"}
	found, err := query[logPoseID](ctx, l, name, request)
	ids := make([]int64, len(found))
	for i, r := range found {
		ids[i] = r.ID
	}
	return ids, err
}

func (l *logPose) CreateVectors(ctx context.Context, dims int) error {
	return l.create(ctx, "vectors", "id", object{"name": "id", "type": "int"},
		object{"name": "rank", "type": "int"}, object{"name": "near", "type": "int"},
		object{"name": "embedding", "type": "vector", "dim": dims, "metric": "cosine"})
}

func packed(vector []float32) string {
	raw, _ := binary.Append(make([]byte, 0, 4*len(vector)), binary.LittleEndian, vector)
	return base64.StdEncoding.EncodeToString(raw)
}

func (l *logPose) PutVectors(ctx context.Context, rows []VectorRow) error {
	type row struct {
		ID        int64  `json:"id"`
		Rank      int32  `json:"rank"`
		Near      int32  `json:"near"`
		Embedding string `json:"embedding"`
	}
	out := make([]row, len(rows))
	for i, r := range rows {
		out[i] = row{r.ID, r.Rank, r.Near, packed(r.Vector)}
	}
	return put(ctx, l, "vectors", out)
}

func (l *logPose) SettleVectors(ctx context.Context) error { return l.settle(ctx, "vectors") }

// Efforts are the recall to ask for, in thousandths.
func (l *logPose) Efforts() []int {
	return []int{700, 800, 850, 900, 925, 950, 970, 980, 990, 995, 997, 998, 999}
}

func (l *logPose) Search(ctx context.Context, vector []float32, k, effort int, filter *Filter) ([]int64, error) {
	request := object{"limit": k, "near": object{
		"field": "embedding", "vector": packed(vector), "recall": float64(effort) / 1000,
	}}
	if filter != nil {
		request["filter"] = compare(filter.Field, "<", filter.Below)
	}
	return l.nearestIDs(ctx, "vectors", request)
}

type logPoseSparse struct {
	Dims    []uint32  `json:"dims"`
	Weights []float32 `json:"weights"`
}

func (l *logPose) CreateRanked(ctx context.Context, words bool) error {
	content := object{"name": "terms", "type": "sparse"}
	if words {
		content = object{"name": "text", "type": "string", "index": "words"}
	}
	return l.create(ctx, "ranked", "id", object{"name": "id", "type": "int"}, content)
}

func (l *logPose) PutRanked(ctx context.Context, rows []RankedRow) error {
	type row struct {
		ID    int64          `json:"id"`
		Text  string         `json:"text,omitempty"`
		Terms *logPoseSparse `json:"terms,omitempty"`
	}
	out := make([]row, len(rows))
	for i, r := range rows {
		out[i] = row{ID: r.ID, Text: r.Text}
		if r.Terms != nil {
			out[i].Terms = &logPoseSparse{r.Terms, r.Weights}
		}
	}
	return put(ctx, l, "ranked", out)
}

func (l *logPose) SettleRanked(ctx context.Context) error { return l.settle(ctx, "ranked") }

func (l *logPose) SearchRanked(ctx context.Context, q RankedRow, k int) ([]int64, error) {
	if q.Terms == nil {
		return l.nearestIDs(ctx, "ranked", object{"limit": k, "words": object{"field": "text", "text": q.Text}})
	}
	return l.nearestIDs(ctx, "ranked", object{"limit": k,
		"sparse": object{"field": "terms", "dims": q.Terms, "weights": q.Weights}})
}
