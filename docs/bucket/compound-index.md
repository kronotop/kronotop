---
title: "Compound Indexes"
description: "A compound index covers multiple fields in a defined order."
---

## Introduction

A compound index covers several fields in a fixed order. A query that filters on `category` and `price` can use one
scan of a compound index on `(category, price)` instead of two single-field indexes. Create one when your queries often
filter on the same fields together.

## Creation

Compound indexes are defined with the `$compound` key in the index schema. Each entry holds an ordered list of fields.
The full schema of one entry is:

```
{
  "$compound": [
    {
      "name": "<name>",
      "unique": true|false,
      "collation": <collation>,
      "fields": [
        {
          "selector": "<field>",
          "bson_type": "<type>",
          "direction": "asc|desc",
          "nulls": "first|last",
          "multi_key": true|false
        },
        ...
      ]
    }
  ]
}
```

Only `selector` and `bson_type` are required. See [BUCKET.INDEX CREATE](commands/bucket-index.md#compound-indexes) for
each property and its default.

A two-field compound index:

```kronotop
BUCKET.INDEX CREATE products '{
  "$compound": [{
    "name": "idx_cat_price",
    "fields": [
      {"selector": "category", "bson_type": "string"},
      {"selector": "price", "bson_type": "double"}
    ]
  }]
}'
```

A three-field compound index:

```kronotop
BUCKET.INDEX CREATE orders '{
  "$compound": [{
    "fields": [
      {"selector": "status", "bson_type": "string"},
      {"selector": "region", "bson_type": "string"},
      {"selector": "created_at", "bson_type": "datetime"}
    ]
  }]
}'
```

If `name` is omitted, a name is auto-generated from the selectors and types.

### Multi-key

A compound index with a `multi_key` field for array element indexing:

```kronotop
BUCKET.INDEX CREATE products '{
  "$compound": [{
    "fields": [
      {"selector": "category", "bson_type": "string"},
      {"selector": "tags", "bson_type": "string", "multi_key": true}
    ]
  }]
}'
```

Each element in the `tags` array is indexed as a separate entry. At most one field in a compound index may have
`multi_key` enabled.

### Sort order and null position

Each field can set its own `direction` and `nulls`:

```kronotop
BUCKET.INDEX CREATE products '{
  "$compound": [{
    "fields": [
      {"selector": "category", "bson_type": "string"},
      {"selector": "price", "bson_type": "double", "direction": "desc", "nulls": "first"}
    ]
  }]
}'
```

This index keeps categories in ascending order. Inside each category it keeps nulls first, then prices from the
highest to the lowest. The values and defaults are the same as for a single-field index. See
[Sort order and null position](single-field-index.md#sort-order-and-null-position).

### Collation

Compound indexes support an optional `collation` at the index level for locale-aware string ordering:

```kronotop
BUCKET.INDEX CREATE products '{
  "$compound": [{
    "fields": [
      {"selector": "category", "bson_type": "string"},
      {"selector": "price", "bson_type": "double"}
    ],
    "collation": {"locale": "en"}
  }]
}'
```

A compound index can set `collation` only when it has at least one `string` field. If the index does not set
`collation`, its `string` fields use the collation of the bucket. See [Collation](collation.md) for full details.

### Unique

Set `unique: true` on a compound index to allow each combination of field values in only one document:

```kronotop
BUCKET.INDEX CREATE users '{
  "$compound": [{
    "unique": true,
    "fields": [
      {"selector": "name", "bson_type": "string"},
      {"selector": "age", "bson_type": "int32"}
    ]
  }]
}'
```

With the index above on the `users` bucket, uniqueness is checked on the `(name, age)` pair. Two users can have the
same `name` if their `age` values differ. An insert, update, or upsert that creates a `(name, age)` pair that already
exists in `users` fails with a `DUPLICATEKEY` error. The index is not sparse, so a document without `name` or `age` is
indexed with `null` for that field. When one document in `users` has neither field, a second document that also has
neither field fails, because both have the key `(null, null)`.

### Single-field and compound indexes in one schema

Single-field and compound indexes can be defined in the same schema:

```kronotop
BUCKET.INDEX CREATE products '{
  "email": {"bson_type": "string"},
  "$compound": [{
    "name": "idx_cat_price",
    "fields": [
      {"selector": "category", "bson_type": "string"},
      {"selector": "price", "bson_type": "double"}
    ]
  }]
}'
```

See [BUCKET.INDEX CREATE](commands/bucket-index.md#bucketindex-create) for the full command reference.

## The prefix rule

Field order in a compound index matters. The query engine matches filters to the index fields from left to right.
This is the prefix rule.

1. The engine walks the index fields in order. When a field has no matching filter, the walk stops. Later fields are
   not matched, even if they have filters.
2. Every matched field before the last one must use equality (`$eq` or `$in`). Only the last matched field may use a
   range operator (`$gt`, `$gte`, `$lt`, `$lte`), so the walk stops after the first range.
3. The engine matches at most one `$in` filter. A second `$in` field stops the walk and becomes a residual filter.
   See [$in](#in).
4. A single equality, `$in` or range filter on the first field is enough to use the compound index. When that field
   also has a single-field index, the query engine generally prefers the single-field index, unless SORTBY makes the
   compound index a better choice. See [Natural sort order](#natural-sort-order).

### Example: compound index on `(a, b, c)`

These examples assume that `a` has no single-field index.

| Query filters                                  | Fields matched | Compound index used? | Why                                                        |
|------------------------------------------------|----------------|----------------------|------------------------------------------------------------|
| `a = 1, b = 2, c = 3`                          | `a, b, c`      | Yes                  | Full prefix, all equality                                  |
| `a = 1, b = 2`                                 | `a, b`         | Yes                  | Two-field equality prefix                                  |
| `a = 1, b > 5`                                 | `a, b`         | Yes                  | Equality on `a`, range on `b` (last matched)               |
| `a = 1, b > 5, b < 10`                         | `a, b`         | Yes                  | Equality on `a`, range bounds on `b`                       |
| `a = 1, b = 2, c > 100`                        | `a, b, c`      | Yes                  | Equality prefix on `a, b`, range on `c` (last matched)     |
| `a = 1, b > 5, c = 3`                          | `a, b`         | Yes                  | Range on `b` stops the walk; `c` becomes a residual filter |
| `{"a": {"$in": [1, 2]}, "b": 5}`               | `a, b`         | Yes                  | `$in` on `a` runs one scan for each value                  |
| `{"a": {"$in": [1, 2]}, "b": {"$in": [5, 6]}}` | `a` only       | Yes                  | Second `$in` stops the walk; `b` becomes a residual filter |
| `a = 1`                                        | `a` only       | Yes                  | Equality on `a`, the first field                           |
| `a = 1, c = 3`                                 | `a` only       | Yes                  | Compound scan on `a`; `c` becomes a residual filter        |
| `a > 5`                                        | `a` only       | Yes                  | Range on `a`, the first field                              |
| `a > 5, b = 2`                                 | `a` only       | Yes                  | Range on `a` stops the walk; `b` becomes a residual filter |
| `b = 2, c = 3`                                 | none           | No                   | `a` has no filter; walk stops immediately                  |

If the compound index is not used, the query uses a single-field index if one exists, or a full scan.

## Supported operators

These operators can be matched to a compound index:

| Operator | Role in compound index                                    |
|----------|-----------------------------------------------------------|
| `$eq`    | Equality, can appear on any matched field                 |
| `$in`    | Equality on a list of values, on at most one field        |
| `$gt`    | Range, only on the last matched field                     |
| `$gte`   | Range, only on the last matched field                     |
| `$lt`    | Range, only on the last matched field                     |
| `$lte`   | Range, only on the last matched field                     |

The last matched field can have both a lower and an upper bound. For example, `a = 1, b > 5, b < 10` uses the compound
index with both bounds on `b`.

Operators such as `$ne` and `$nin` are not matched to a compound index. When a filter on an index field uses one of
them, the prefix walk stops at that field.

### $in

The compound index treats a `$in` filter as an equality filter. The engine runs one index scan for each value in the
list and merges the results. A document that matches more than one value is returned only once.

Example: compound index `idx_a_b` on `(a, b)`.

```kronotop
127.0.0.1:5484> BUCKET.EXPLAIN compound_in_test '{"a": {"$in": [1, 2]}, "b": 5}'
1# "is_cached" => (false)
2# "planner_version" => (integer) 1
3# "plan" =>
   1# "nodeType" => "Union"
   2# "id" => (integer) 12
   3# "operation" => "UNION"
   4# "children" =>
      1) 1# "nodeType" => "CompoundIndexScan"
         2# "id" => (integer) 10
         3# "scanType" => "COMPOUND_INDEX_SCAN"
         4# "index" => "idx_a_b"
         5# "filters" =>
            1) 1# "selector" => "a"
               2# "operator" => "EQ"
               3# "operand" => "?1"
            2) 1# "selector" => "b"
               2# "operator" => "EQ"
               3# "operand" => "?0"
      2) 1# "nodeType" => "CompoundIndexScan"
         2# "id" => (integer) 11
         3# "scanType" => "COMPOUND_INDEX_SCAN"
         4# "index" => "idx_a_b"
         5# "filters" =>
            1) 1# "selector" => "a"
               2# "operator" => "EQ"
               3# "operand" => "?2"
            2) 1# "selector" => "b"
               2# "operator" => "EQ"
               3# "operand" => "?0"
```

The plan has one scan for `a = 1` and one for `a = 2`. Both scans use `b = 5`. The same query written as
`{"$or": [{"a": 1, "b": 5}, {"a": 2, "b": 5}]}` gets a plan with the same two scans.

When a query has only a `$in` filter on the first index field, and that field also has a single-field index, the query
uses the single-field index. With two or more SORTBY fields, the query uses the compound index instead, if that index
provides the SORTBY order.

## Trade-offs vs. single-field indexes

A compound index helps in two cases:

- Equality filters on several fields. A query on `category = "electronics", price = 29.99` is one scan of a
  `(category, price)` compound index. With two single-field indexes, it would be two scans and an intersection.
- Equality on some fields and a range on the next one. A query on `status = "active", created_at > "2025-01-01"` is one
  range scan inside the `status = "active"` part of the index.

A single-field index is the better choice in two cases:

- The query filters on one field, and that field has a single-field index. Its keys are smaller, so the scan costs less
  than a scan of a compound index on the same field. When both indexes exist, the query engine generally uses the
  single-field index, unless a compound index can also provide the SORTBY order. See
  [Natural sort order](#natural-sort-order).
- Different queries filter on different fields. If some queries filter only on `a` and others only on `b`, two
  single-field indexes serve both. A compound index on `(a, b)` only helps queries that filter on `a`.

A compound index costs more than a single-field index. Each entry stores the values of all its fields, so the keys get
larger and the index needs more storage with each field you add. The background build also takes longer, because it
reads all index fields of each document.

Create a compound index for a query pattern you already have. If you always query `status` and `region` together, an
index on `(status, region)` fits.

## Residual predicates

When a compound index matches only a prefix of the query's filters, the other filters become residual predicates. The
engine checks them on each candidate document that the index scan returns.

Example: with a compound index on `(a, b)` and a query `a = 1, b = 2, c = 3`:

- The compound index scan handles `a = 1, b = 2`.
- `c = 3` is a residual predicate.

```kronotop
BUCKET.QUERY items '{"a": 1, "b": 2, "c": 3}'
```

Residual predicates do not change the query result. They only run without an index. If `c` has its own single-field
index, the query engine may use it separately.

## Leading prefix scans

A single equality, `$in` or range filter on the first field is enough for a compound index scan, even when no other
field is matched. When that field also has a single-field index, the query engine generally uses the single-field index,
unless a compound index can also provide the SORTBY order.

For example, take a compound index on `(a, b)` and a single-field index on `a`. The query `a = 1` uses the single-field
index. The same query with SORTBY `a ASC, b ASC` uses the compound index, because only the compound index keeps `b` in
order inside `a = 1`.

```kronotop
BUCKET.QUERY items '{"a": 1}'
BUCKET.QUERY items '{"a": 1}' SORTBY a ASC, b ASC
```

A `$in` filter works the same way. The query `{"a": {"$in": [1, 2]}}` uses the single-field index. With SORTBY `a ASC, b ASC`, it
uses the compound index, which runs one scan for each value in the order of the values.

```kronotop
BUCKET.QUERY items '{"a": {"$in": [1, 2]}}'
BUCKET.QUERY items '{"a": {"$in": [1, 2]}}' SORTBY a ASC, b ASC
```

### Example: compound index on `(a, b)`

These examples assume that `a` has no single-field index.

| Query filters            | Compound index scan                              |
|--------------------------|--------------------------------------------------|
| `a = 1`                  | Equality scan on `a`                             |
| `{"a": {"$in": [1, 2]}}` | One equality scan on `a` for each value          |
| `a >= 20`                | Range scan on `a`                                |
| `a > 5, a < 30`          | Range scan on `a` with both bounds               |
| `a > 3, b > 10`          | Range scan on `a`, `b > 10` is a residual filter |

## Natural sort order

A compound index keeps its entries sorted. When a scan reads them in the SORTBY order, the engine does not sort the
results in memory. An index on `(a, b)` sorts its entries by `a`, and entries with the same `a` by `b`:

```
(1, 5) (1, 9) (2, 3) (2, 7)
```

### SORTBY follows the index from the left

A scan reads the entries in index order, so SORTBY must name the index fields from the left:

```
SORTBY a       works
SORTBY a, b    works
SORTBY b       fails, b comes out as 5, 9, 3, 7
```

SORTBY cannot skip an index field. On an index on `(a, b, c)`, `SORTBY a, c` fails. A SORTBY field that is not in the
index fails too.

### Equality filters

An equality filter removes its field from this check. With `a = 1`, the scan reads only `(1, 5) (1, 9)`. Every entry
has the same `a`, so the entries are sorted by `b`:

```
a = 1, SORTBY b       works
a = 1, SORTBY a, b    works
```

A SORTBY that names only fields with an equality filter always works, in any direction.

### Sort direction

Each index field is ascending or descending. If every SORTBY field has the same direction as its index field, the
engine reads the index forward. If every SORTBY field has the opposite direction, it reads the index backward. A mix
of the two fails.

### $in filters

A `$in` filter runs one scan for each value, from the smallest value to the largest, whatever the order in the list.
If SORTBY names the `$in` field with `DESC`, the scans run from the largest value to the smallest.
`{"a": {"$in": [2, 1]}}` runs two scans:

```
scan a = 1    (1, 5) (1, 9)
scan a = 2    (2, 3) (2, 7)
```

The result is sorted by `a`. It is sorted by `b` only inside one scan:

```
SORTBY a       works
SORTBY a, b    works
SORTBY b       fails, b comes out as 5, 9, 3, 7
```

So the `$in` field must be the first SORTBY field. Fields with an equality filter can come before it. SORTBY can also
name only fields with an equality filter. In any other case, the engine does not use the `$in` filter in the index
scan. It checks the filter on each document as a residual filter. A `$in` list with one value is an equality filter.

### Multi-key fields

A multi-key field stores one entry for each array element, so one document can have several entries in the index. An
index with a multi-key field cannot give the order for two or more SORTBY fields. A `$in` filter on such an index
never gives the SORTBY order, because a document with `a = [1, 2]` is in both scans. A query with no filter never uses
an index with a multi-key field for SORTBY.

### Example: compound index on `(a, b, c)`, all fields ascending

| Query filters                    | SORTBY                       | Index provides sort? | Why                                                   |
|----------------------------------|------------------------------|----------------------|-------------------------------------------------------|
| `a = 1, b = 2`                   | `c ASC`                      | Yes                  | Equality on a, b. First field without equality is c   |
| `a = 1, b >= 5`                  | `b ASC`                      | Yes                  | Equality on a. First field without equality is b      |
| `a = 1, b >= 5`                  | `c ASC`                      | No                   | First field without equality is b, not c              |
| `a = 1`                          | `b DESC`                     | Yes                  | Equality on a. The index is read backward             |
| `a = 1`                          | `c ASC`                      | No                   | First field without equality is b, not c              |
| none                             | `a ASC, b ASC`               | Yes                  | Sort fields follow the index from the left            |
| none                             | `a DESC, b DESC`             | Yes                  | All directions opposite, read backward                |
| none                             | `a ASC, b DESC`              | No                   | Mixed directions                                      |
| none                             | `a ASC, c ASC`               | No                   | b is skipped                                          |
| none                             | `b ASC, c ASC`               | No                   | Sort fields do not start at a                         |
| none                             | `a ASC, b ASC, c ASC, d ASC` | No                   | d is not in the index                                 |
| `a = 1`                          | `b ASC, c ASC`               | Yes                  | Equality on a. Sort fields start at b                 |
| `a = 1`                          | `a ASC, b ASC`               | Yes                  | Equality on a. Sort fields start at b                 |
| `a = 1`                          | `a DESC`                     | Yes                  | Only equality fields, direction does not matter       |
| `{"a": {"$in": [1, 2]}, "b": 5}` | `a ASC`                      | Yes                  | Scans run in the order of the a values                |
| `{"a": 1, "b": {"$in": [5, 6]}}` | `a ASC, b ASC`               | Yes                  | Equality on a. Scans run in the order of the b values |
| `{"a": {"$in": [1, 2]}}`         | `b ASC`                      | No                   | a has two values, so b is not in order                |

A SORTBY with two or more fields always needs a compound index. See [SORTBY](sortby.md).

## Constraints

- A compound index has at least two fields. For one field, create a single-field index.
- A compound index has at most 32 fields.
- At most one field can set `multi_key`. An index with two or more multi-key fields is rejected when you create it.
- A unique compound index cannot contain a multi-key field. See [Unique](#unique).
- A selector can appear only once in a compound index. An index that names a selector twice is rejected.
- Each field has a declared BSON type, and the same strict type rules apply as for single-field indexes. See
  [Strict Types](strict-types.md).
- Index names must be unique across all single-field and compound indexes in the bucket.

When `BUCKET.UPDATE` changes a field that overlaps any field of a compound index, the engine rebuilds the document's
entry in that index as a whole. The path overlap rules are the same as for single-field indexes. See
[Index maintenance on updates](single-field-index.md#index-maintenance-on-updates).

## Practical example

Create a bucket and a compound index on `(category, price)`:

```kronotop
BUCKET.CREATE products
BUCKET.INDEX CREATE products '{
  "$compound": [{
    "name": "idx_cat_price",
    "fields": [
      {"selector": "category", "bson_type": "string"},
      {"selector": "price", "bson_type": "double"}
    ]
  }]
}'
```

Insert some documents:

```kronotop
BUCKET.INSERT products DOCS '{"category": "electronics", "price": 299.99, "name": "Headphones"}'
BUCKET.INSERT products DOCS '{"category": "electronics", "price": 49.99, "name": "USB Cable"}'
BUCKET.INSERT products DOCS '{"category": "books", "price": 19.99, "name": "Design Patterns"}'
BUCKET.INSERT products DOCS '{"category": "electronics", "price": 999.99, "name": "Laptop"}'
```

A query with equality on both fields uses the whole compound index:

```kronotop
127.0.0.1:5484> BUCKET.QUERY products '{
  "category": {"$eq": "electronics"},
  "price": {"$eq": 299.99}
}'
1# "cursor_id" => (integer) -1
2# "entries" => 1) {"_id": "69ce887e6597b10d87d13511", "category": "electronics", "price": 299.99, "name": "Headphones"}
```

A query with equality on `category` and a range on `price` also uses the compound index:

```kronotop
127.0.0.1:5484> BUCKET.QUERY products '{
  "category": {"$eq": "electronics"},
  "price": {"$gt": 100.0}
}'
1# "cursor_id" => (integer) -1
2# "entries" =>
   1) {"_id": "69ce887e6597b10d87d13511", "category": "electronics", "price": 299.99, "name": "Headphones"}
   2) {"_id": "69ce88886597b10d87d13514", "category": "electronics", "price": 999.99, "name": "Laptop"}
```

A query that filters only on `price` cannot use the compound index:

```kronotop
127.0.0.1:5484> BUCKET.QUERY products '{"price": {"$gt": 20.0}}'
1# "cursor_id" => (integer) -1
2# "entries" =>
   1) {"_id": "69ce887e6597b10d87d13511", "category": "electronics", "price": 299.99, "name": "Headphones"}
   2) {"_id": "69ce88816597b10d87d13512", "category": "electronics", "price": 49.99, "name": "USB Cable"}
   3) {"_id": "69ce88886597b10d87d13514", "category": "electronics", "price": 999.99, "name": "Laptop"}
```

`price` is the second field of the index, and the prefix rule needs a filter on `category` first. Without it, the query
uses a single-field index on `price` if one exists, or a full scan. This bucket has no index on `price`, so the plan is
a full scan:

```kronotop
127.0.0.1:5484> BUCKET.EXPLAIN products '{"price": {"$gt": 20.0}}'
1# "is_cached" => (true)
2# "planner_version" => (integer) 1
3# "plan" =>
   1# "nodeType" => "FullScan"
   2# "id" => (integer) 1
   3# "scanType" => "FULL_SCAN"
   4# "index" => "primary-index"
   5# "predicate" =>
      1# "type" => "PREDICATE"
      2# "selector" => "price"
      3# "operator" => "GT"
      4# "operand" => "?0"
```
