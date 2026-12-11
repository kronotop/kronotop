---
title: "Single-Field Indexes"
description: "A single-field index covers one field in a document."
---

## Introduction

A single-field index covers one field in a document. It accelerates queries that filter on that field by allowing the
query engine to scan the index instead of reading every document in the bucket. Single-field indexes are the most common
index type. Start with one when your queries filter on individual fields.

## Creation

Single-field indexes are defined as top-level keys in the index schema. Each key is a field selector, and the value
holds the index properties. The full schema of one entry is:

```
{
  "<field>": {
    "bson_type": "<type>",
    "direction": "asc|desc",
    "nulls": "first|last",
    "multi_key": true|false,
    "name": "<name>",
    "unique": true|false,
    "collation": <collation>
  }
}
```

Only `bson_type` is required. See [BUCKET.INDEX CREATE](commands/bucket-index.md#single-field-indexes) for each
property and its default.

A single-field index:

```kronotop
BUCKET.INDEX CREATE users '{"username": {"bson_type": "string"}}'
```

With a custom name:

```kronotop
BUCKET.INDEX CREATE users '{"username": {"bson_type": "string", "name": "idx_username"}}'
```

If `name` is omitted, a name is auto-generated from the selector and type. For example, `username` with type `string`
produces `selector:username.bsonType:STRING`.

Multiple single-field indexes can be created in one command:

```kronotop
BUCKET.INDEX CREATE users '{"age": {"bson_type": "int32"}, "email": {"bson_type": "string"}}'
```

### Nested fields

Use dot notation to index fields inside nested objects:

```kronotop
BUCKET.INDEX CREATE users '{"address.city": {"bson_type": "string"}}'
```

Given a document `{"address": {"city": "Istanbul", "zip": "34000"}}`, the selector `address.city` reaches `"Istanbul"`.
See [Dot Notation](dot-notation.md) for the full path syntax.

### Collation

String-typed indexes can specify a collation to control comparison rules:

```kronotop
BUCKET.INDEX CREATE users '{"username": {"bson_type": "string", "collation": {"locale": "tr"}}}'
```

When a query uses a collation, the query engine only selects an index if its collation is compatible.
See [Collation](collation.md) for details.

### Unique

Set `unique: true` to reject any document whose value on the field already exists in the bucket:

```json
{
  "email": {
    "bson_type": "string",
    "unique": true
  }
}
```

With the command:

```kronotop
BUCKET.INDEX CREATE users '{"email": {"bson_type": "string", "unique": true}}'
```

A duplicate value is rejected with a `DUPLICATEKEY` error at insert, update, or upsert time. The
message names the field and the offending value, for example `Duplicate key: 'email' a@kronotop.com`.

A unique index is not sparse. A missing field and an explicit `null` are both indexed as `null`, and
`null` counts as a value. Only one document may leave the field out; a second document without the
field collides on the `null` key.

A unique index cannot be multi-key.

### Sort order and null position

`direction` defaults to `asc`. `nulls` defaults to `first` on an ascending index and `last` on a descending index. The
values of both properties are not case-sensitive.

Set `direction` to `desc` to keep the entries in descending order:

```kronotop
BUCKET.INDEX CREATE products '{"price": {"bson_type": "double", "direction": "desc"}}'
```

A query that uses this index without `SORTBY` returns the highest price first.

A missing field and an explicit `null` are both indexed as `null`. `nulls` sets where these entries are kept, `first`
or `last`:

```kronotop
BUCKET.INDEX CREATE products '{"price": {"bson_type": "double", "direction": "desc", "nulls": "first"}}'
```

Range operators (`$gt`, `$gte`, `$lt`, `$lte`) never return documents with a `null` or missing field, whatever the
null position is. `SORTBY` works in both directions on any index. See
[Null and Missing Field Handling](sortby.md#null-and-missing-field-handling) for where nulls appear in sorted results.

See [BUCKET.INDEX CREATE](commands/bucket-index.md#bucketindex-create) for the full command reference.

## Supported operators

The following operators can use a single-field index:

| Operator     | Behavior                                                                                                                                             |
|--------------|------------------------------------------------------------------------------------------------------------------------------------------------------|
| `$eq`        | Equality lookup. Point scan on the index.                                                                                                            |
| `$ne`        | Not-equal scan. Not supported on multi-key indexes (falls back to full scan).                                                                        |
| `$gt`        | Range scan for values strictly greater than the operand.                                                                                             |
| `$gte`       | Range scan for values greater than or equal to the operand.                                                                                          |
| `$lt`        | Range scan for values strictly less than the operand.                                                                                                |
| `$lte`       | Range scan for values less than or equal to the operand.                                                                                             |
| `$in`        | Transformed into multiple equality scans combined with OR.                                                                                           |
| `$nin`       | Transformed into multiple not-equal scans combined with AND. Not supported on multi-key.                                                             |
| `$elemMatch` | Matches documents where at least one array element satisfies the sub-filter. Uses the index when combined with a multi-key index on the array field. |

Range operators can be combined. For example, `{age: {$gte: 18, $lt: 65}}` produces a bounded range scan on a
single-field index.

The following operators never use an index. Each one triggers a full scan for its predicate:

| Operator  | Why not indexed                                              |
|-----------|--------------------------------------------------------------|
| `$all`    | Requires checking that all elements are present in an array. |
| `$size`   | Requires counting array elements.                            |
| `$exists` | Requires checking field presence, not field value.           |

## Multi-key indexes

When a field contains an array, set `multi_key: true` to index each array element separately:

```kronotop
BUCKET.INDEX CREATE products '{"tags": {"bson_type": "string", "multi_key": true}}'
```

For an array of objects, use dot notation with `multi_key`:

```kronotop
BUCKET.INDEX CREATE users '{"orders.total": {"bson_type": "int32", "multi_key": true}}'
```

Given a document `{"orders": [{"total": 120}, {"total": 45}]}`, the selector `orders.total` with `multi_key: true`
indexes both `120` and `45` as separate entries. A query `{"orders.total": {$gt: 100}}` matches this document because at
least one element satisfies the condition.

### Limitations

- A document can have several entries in a multi-key index, so the order of returned documents is not guaranteed.
- Each array element gets its own index entry, so a multi-key index grows with the size of the arrays.
- Only array elements that match the declared BSON type are indexed. Elements of other types are skipped.
- `$ne` and `$nin` fall back to a full scan. On a multi-key index they would find documents where any element is not
  equal to the value, but the correct result is documents where no element equals the value. The query engine skips the
  index to avoid wrong results.

## Index maintenance on updates

When `BUCKET.UPDATE` modifies a document, every index whose selector overlaps a modified field path is brought in sync
with the new document content. A selector overlaps a modified path in three cases:

- The same field: setting or unsetting `age` refreshes an index on `age`.
- A parent path: replacing `tags` as a whole refreshes an index on `tags.name`, because the update rewrites everything
  under `tags`.
- A nested path: setting `tags.0` refreshes an index on `tags`, because an element of the indexed array changed.

For example, with an index on `tags.name` and the document `{"tags": [{"name": "java"}, {"name": "kotlin"}]}`, the
update `{"$set": {"tags": [{"name": "go"}]}}` removes the `java` and `kotlin` entries and indexes `go`.

Indexes on unrelated or sibling fields are left untouched. Setting `meta.name` does not modify an index on `meta.color`.

After an update, an index always matches the current document, the same as if the document had been freshly inserted.

## The primary index

Every bucket has a built-in primary index on the `_id` field:

- Name: `primary-index`
- Selector: `_id`
- Type: `objectid`
- Status: always `READY`

The primary index is created automatically when the bucket is created. It cannot be dropped.

The primary index is a regular single-field index and supports the same operators as any other single-field index: `$eq`
for point lookups, `$gt`, `$gte`, `$lt`, `$lte` for range scans, and `$in` for multi-value lookups. It can also be used
with `SORTBY _id ASC|DESC` to iterate documents in insertion order.

Like other single-field indexes, the primary index can be analyzed with `BUCKET.INDEX ANALYZE` to collect histogram
statistics for selectivity estimation.

## Query engine behavior

When a query has a filter on a single field, the query engine checks for a matching single-field index. If one exists
and is in `READY` status, the engine uses it.

When a single-field index and a compound index cover the same field, the engine usually picks the single-field index. If
the query uses `SORTBY` and the filter operator is `$eq`, the engine picks a compound index on the filter field and the
sort field instead, because that index both filters and returns sorted output.

For queries with multiple filters on different fields, the query engine can use multiple single-field indexes
independently. Each index produces a set of candidate documents, and the engine intersects the results.

## Constraints

- Supported BSON types: `string`, `int32`, `int64`, `double`, `boolean`, `datetime`, `timestamp`, `binary`, `objectid`.
  The `decimal128` type is not yet fully supported for indexing.
- Index names must be unique across all indexes (single-field, compound, and vector) in the bucket.
- With `unique: true`, each indexed value may appear in at most one document, and a missing field counts as `null`. A
  unique index cannot be multi-key. See [Unique](#unique).
- Each index has a declared BSON type. Values that don't match it are rejected with `strict_types = true` or silently
  skipped with `strict_types = false`. See [Strict Types](strict-types.md).
- A single-field index holds values of exactly one BSON type. There is no mixed-type index.

## Practical example

The examples below use RESP3 protocol output. Switch to RESP3 with `HELLO 3` before running the commands.

Create a bucket with a single-field index on `age`:

```kronotop
127.0.0.1:5484> BUCKET.CREATE users INDEXES '{
  "age": {"bson_type": "int32", "name": "idx_age"}
}'
OK
```

Insert some documents:

```kronotop
BUCKET.INSERT users DOCS '{"name": "Alice", "age": 30}'
BUCKET.INSERT users DOCS '{"name": "Bob", "age": 25}'
BUCKET.INSERT users DOCS '{"name": "Charlie", "age": 40}'
BUCKET.INSERT users DOCS '{"name": "Diana", "age": 22}'
```

An equality query uses the index for a point lookup:

```kronotop
127.0.0.1:5484> BUCKET.QUERY users '{"age": {"$eq": 30}}'
1# "cursor_id" => (integer) -1
2# "entries" => 1) {"_id": "69ce9b496597b10d87d13515", "name": "Alice", "age": 30}
```

A range query uses the index for a range scan:

```kronotop
127.0.0.1:5484> BUCKET.QUERY users '{"age": {"$gte": 25, "$lt": 40}}'
1# "cursor_id" => (integer) -1
2# "entries" =>
   1) {"_id": "69ce9b4a6597b10d87d13516", "name": "Bob", "age": 25}
   2) {"_id": "69ce9b496597b10d87d13515", "name": "Alice", "age": 30}
```

The query returns Bob (25) and Alice (30). `$lt: 40` excludes Charlie (40), and `$gte: 25` excludes Diana (22).

`BUCKET.EXPLAIN` confirms the index scan:

```kronotop
127.0.0.1:5484> BUCKET.EXPLAIN users '{"age": {"$gte": 25, "$lt": 40}}'
1# "is_cached" => (true)
2# "planner_version" => (integer) 1
3# "plan" =>
   1# "nodeType" => "RangeScan"
   2# "id" => (integer) 6
   3# "scanType" => "RANGE_SCAN"
   4# "index" => "idx_age"
   5# "selector" => "age"
   6# "lowerBound" => "?0"
   7# "upperBound" => "?1"
   8# "includeLower" => (true)
   9# "includeUpper" => (false)
```
