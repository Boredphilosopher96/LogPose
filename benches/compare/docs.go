package main

import (
	"encoding/binary"
	"encoding/hex"
	"sort"
)

const (
	tenantRows   = 1000    // consecutive keys that share a partition where a system has partitions
	scoreSpan    = 1 << 31 // Score is uniform in [0, scoreSpan)
	buckets      = 10
	resultRows   = 100  // expected rows per scan or index query
	payloadBytes = 1000 // hex text, so it compresses at most 2:1
)

func mix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// docSet generates rows as a pure function of (key, version), so any answer
// can be checked without keeping the data.
type docSet struct{ rows int64 }

func (s docSet) doc(key int64, version uint64) Doc {
	h := mix(uint64(key) ^ mix(version))
	var raw [payloadBytes / 2]byte
	x := h
	for i := 0; i+8 <= len(raw); i += 8 {
		x = mix(x)
		binary.LittleEndian.PutUint64(raw[i:], x)
	}
	return Doc{
		Key:      key,
		Category: int32(mix(h+1) % uint64(s.categories())),
		Bucket:   int32(mix(h+2) % buckets),
		Score:    int64(mix(h+3) % scoreSpan),
		Payload:  hex.EncodeToString(raw[:]),
	}
}

func (s docSet) categories() int64 { return max(1, s.rows/resultRows) }

// scoreWidth is the Score range that matches about resultRows rows.
func (s docSet) scoreWidth() int64 { return scoreSpan * resultRows / s.rows }

// docOracle answers the index queries over version 0 of the rows.
type docOracle struct{ docs []Doc }

func newDocOracle(s docSet) docOracle {
	docs := make([]Doc, s.rows)
	for k := range docs {
		docs[k] = s.doc(int64(k), 0)
		docs[k].Payload = ""
	}
	return docOracle{docs}
}

func (o docOracle) keys(match func(Doc) bool) []int64 {
	keys := []int64{}
	for _, d := range o.docs {
		if match(d) {
			keys = append(keys, d.Key)
		}
	}
	return keys
}

func sortedKeys(docs []Doc) []int64 {
	keys := make([]int64, len(docs))
	for i, d := range docs {
		keys[i] = d.Key
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	return keys
}
