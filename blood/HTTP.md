# HTTP API

Start the server with `logpose --dir data`. It listens on `127.0.0.1:7700`. `--public` accepts other machines, and there is no authentication yet. Bodies and replies are JSON.

| Request | Does |
| --- | --- |
| `GET /health` | Answers once the server takes requests |
| `GET /v1/collections` | Lists the names |
| `PUT /v1/collections/{name}` | Creates a collection with the schema in the body |
| `GET /v1/collections/{name}` | Its schema, and counts of rows, units and memory |
| `DELETE /v1/collections/{name}` | Drops it |
| `POST /v1/collections/{name}/write` | Puts and deletes rows |
| `POST /v1/collections/{name}/get` | One row by key |
| `POST /v1/collections/{name}/query` | Rows by filter, order, distance or words |
| `POST /v1/collections/{name}/count` | How many rows match a filter |

An error is `{"error": {"code", "message"}}`:

| Status | Code | Meaning |
| --- | --- | --- |
| 400 | `invalid` | The request can't mean anything. The message says why |
| 404 | `not_found` | No such collection, row or route |
| 405 | `method_not_allowed` | The route takes other methods, which `Allow` lists |
| 503 | `busy` | Writes came faster than flushes and merges. Retry after a delay. If it lasts, the keys and indexes need more than `--memory`: only deletes are taken until then |
| 500 | `unknown` | The disk failed during a change, which may or may not have been saved. If the log failed, changes are refused until a restart |
| 500 | `io`, `corrupt` | The disk failed, or stored bytes are damaged |

A body over 32 MiB gets a 413, and a request that finds 1,024 others waiting or running on its connection's thread gets a 503, both without that JSON.

## Schema

```json
{"key": ["id"], "fields": [
  {"name": "id", "type": "int"},
  {"name": "title", "type": "string", "index": "words"},
  {"name": "made", "type": "time"},
  {"name": "tags", "type": "list", "of": "string"},
  {"name": "extra", "type": "json"},
  {"name": "embedding", "type": "vector", "dim": 768, "metric": "cosine"}]}
```

A schema is fixed once created. A `json` field takes new members at any time, and filters reach into it.

| Type | In JSON |
| --- | --- |
| `bool`, `string`, `json` | As they are |
| `int` | 64-bit integer |
| `float` | 64-bit float |
| `time` | RFC 3339 text, or nanoseconds since 1970. Replies use text |
| `bytes` | Base64 |
| `list` | Array of the type in `of`: `bool`, `int`, `float`, `time` or `string` |
| `vector` | Array of numbers, or base64 of little-endian 32-bit floats. For 768 dimensions, base64 is half the size and parses nine times as fast |
| `sparse` | `{"dims": [3, 9], "weights": [0.5, 1.2]}`, with `dims` ascending |

- Limits: 1,024 fields, 16,384 dimensions for a vector and 65,536 for all vectors of a schema, 1,000 bytes for a key, 2 MiB for a row, 1,048,576 writes in a request, 128 bytes for a name, 16 MiB for the paths and values of a JSON document.
- Key fields are `bool`, `int`, `float`, `time` or `string`.
- `metric` is `cosine` (the default; it refuses vectors of length zero), `l2` or `dot`.
- `index` is `auto` (the default), `words` for full text on a string field, or `none`.
- Fields may be null unless they are in the key or say `"nullable": false`.

## Writing

`{"put": [row, ...], "delete": [key, ...]}`. A row is an object. A key is a value, or an array for a key of several fields. A put replaces the whole row with the same key. The request applies as a whole or not at all, puts first. When the reply arrives it is on disk, and every later read sees it.

Send many rows in one request, or many requests at once. Either way they share a disk sync.

## Reading

`get` takes `{"key": 1, "fields": ["title"]}`. `query` takes:

| Member | Meaning |
| --- | --- |
| `near` | `{"field", "vector", "recall"}`: closest vectors. `recall` is 0.95 by default, and 1 compares every match |
| `words` | `{"field", "text"}`: full-text rank |
| `sparse` | `{"field", "dims", "weights"}`: highest dot product |
| `filter` | Only rows that match. See below |
| `order` | A field name, or `{"field", "desc": true}`. Nulls come last |
| `limit` | 10 by default, at most 10,000 |
| `fields` | Which to return. All but vectors by default |
| `after` | The `next` of the previous reply, for the page after it |
| `explain` | `true` adds how the query ran |

The reply is `{"rows": [{"score", "row"}], "next"}`. A higher `score` is better. For `l2` it is minus the squared distance. Several rankings, or an array of them, 16 at most, are joined by reciprocal rank. `score` is there only with a ranking, and `next` only without one, when there are more rows.

## Filters

`{"field": "made", "op": ">=", "value": "2026-01-01T00:00:00Z"}`, or `{"and": [...]}`, `{"or": [...]}`, `{"not": {...}}`.

| `op` | Matches |
| --- | --- |
| `=` `!=` `<` `<=` `>` `>=` | By value |
| `in` | Any of an array of values |
| `contains` | Lists with this item |
| `prefix` | Strings that start with this |
| `is_null` | Null. Takes no `value` |
| `match`, `match_any` | Text with all, or any, of these words |

For a `json` field, `"path": "a.b"` names the member to compare. Filters nest 32 deep at most.
