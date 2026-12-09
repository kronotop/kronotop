---
title: "Compound Indexes"
description: "A compound index covers multiple fields in a defined order."
---

## Introduction

A compound index covers multiple fields in a defined order. Instead of creating separate indexes on `category` and
`price`, a compound index on `(category, price)` lets the query engine satisfy multi-field predicates with a single
index scan. Use compound indexes when your queries consistently filter on the same combination of fields.

## Creation

Compound indexes are defined with the `$compound` key in the index schema. Each entry specifies an ordered list of
fields:

```json
{
  "$compound": [
    {
      "name": "idx_cat_price",
      "fields": [
        {
          "selector": "category",
          "bson_type": "string"
        },
        {
          "selector": "price",
          "bson_type": "double"
        }
      ]
    }
  ]
}
```

With the command:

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

Collation requires at least one `string` field in the compound index. If omitted, the bucket-level collation is
inherited for string fields. See [Collation](collation.md) for full details.

Set `unique: true` at the compound index level to enforce that the combination of all field values is
unique across documents:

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

Uniqueness applies to the whole key. The same `name` with a different `age` is allowed, because the
`(name, age)` combination differs. A duplicate combination is rejected with a `DUPLICATEKEY` error at
insert, update, or upsert time. The index is not sparse: a missing field is indexed as `null`, so a
second document that omits both fields collides on the `(null, null)` key.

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

Field order in a compound index matters. The query engine matches filters against index fields strictly left to right.
This is the prefix rule. It is the most important concept for compound indexes.

The rules are:

1. **Left-to-right matching.** The engine walks the index fields in order. If a field has no matching filter, the walk
   stops. Later fields are not considered even if they have filters.
2. **Equality before range.** All fields before the last matched field must use equality (`$eq` or `$in`). Only the
   last matched field may use a range operator (`$gt`, `$gte`, `$lt`, `$lte`).
3. **Range stops the walk.** Once a range operator is encountered on a field, no further fields are matched. The range
   marks the end of the prefix.
4. **One `$in` per match.** The engine matches at most one `$in` filter. A second `$in` field stops the walk and
   becomes a residual filter. See [$in](#in).
5. **Leading field is sufficient.** A single equality, `$in` or range filter on the leading (first) field is enough to
   activate the compound index. When a single-field index exists for that field, the query engine generally prefers it,
   unless SORTBY makes the compound index a better choice (see [Natural sort order](#natural-sort-order)).

### Example: compound index on `(a, b, c)`

| Query filters                | Fields matched | Compound index used? | Why                                                             |
|------------------------------|----------------|----------------------|-----------------------------------------------------------------|
| `a = 1, b = 2, c = 3`        | `a, b, c`      | Yes                  | Full prefix, all equality                                       |
| `a = 1, b = 2`               | `a, b`         | Yes                  | Two-field equality prefix                                       |
| `a = 1, b > 5`               | `a, b`         | Yes                  | Equality on `a`, range on `b` (last matched)                    |
| `a = 1, b > 5, b < 10`       | `a, b`         | Yes                  | Equality on `a`, range bounds on `b`                            |
| `a = 1, b = 2, c > 100`      | `a, b, c`      | Yes                  | Equality prefix on `a, b`, range on `c` (last matched)          |
| `a = 1, b > 5, c = 3`        | `a, b`         | Yes                  | Range on `b` stops the walk; `c` becomes a residual filter      |
| `a $in [1, 2], b = 5`        | `a, b`         | Yes                  | `$in` on `a` runs one scan for each value                       |
| `a $in [1, 2], b $in [5, 6]` | `a` only       | Yes                  | Second `$in` stops the walk; `b` becomes a residual filter      |
| `a = 1`                      | `a` only       | Yes                  | Single equality on leading field; compound index as fallback    |
| `a = 1, c = 3`               | `a` only       | Yes                  | Compound scan on `a`; `c` becomes a residual filter             |
| `a > 5`                      | `a` only       | Yes                  | Leading prefix range scan on `a`                                |
| `a > 5, b = 2`               | `a` only       | Yes                  | Leading prefix range scan on `a`; `b` becomes a residual filter |
| `b = 2, c = 3`               | none           | No                   | `a` has no filter; walk stops immediately                       |

When the compound index is not used, the query engine falls back to single-field indexes (if available) or a full scan.

## Supported operators

The following operators participate in compound index matching:

| Operator | Role in compound index                                    |
|----------|-----------------------------------------------------------|
| `$eq`    | Equality, can appear on any matched field                 |
| `$in`    | Equality on a list of values, on at most one field        |
| `$gt`    | Range, only on the last matched field                     |
| `$gte`   | Range, only on the last matched field                     |
| `$lt`    | Range, only on the last matched field                     |
| `$lte`   | Range, only on the last matched field                     |

Multiple range operators can apply to the same last field. For example, `a = 1, b > 5, b < 10` uses the compound index
with both range bounds on `b`.

Operators like `$ne` and `$nin` do not participate in compound index matching. If a filter uses one of these
operators on a compound index field, that field is not matched and the prefix walk stops.

### $in

A `$in` filter counts as equality. The engine runs one index scan for each value in the list and merges the results.
A document that matches more than one value is returned once.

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

A `$in` filter alone on the leading field uses the single-field index of that field when one exists. With two or more
SORTBY fields, it uses the compound index when that index provides the order.

## Trade-offs vs. single-field indexes

**When compound indexes win:**

- Multi-field equality lookups. A query on `category = "electronics", price = 29.99` is a single scan on a
  `(category, price)` compound index, instead of two separate index scans followed by an intersection.
- Equality + range patterns. A query on `status = "active", created_at > "2025-01-01"` is a single range scan within the
  `status = "active"` partition.

**When single-field indexes are better:**

- Queries that filter on a single field where a single-field index exists. A single-field index has smaller keys and is
  more efficient than scanning a compound index for the same field. When both exist, the query engine generally prefers
  the single-field index, unless a compound index can also satisfy SORTBY
  (see [Natural sort order](#natural-sort-order)).
- Queries where the fields don't match the prefix order. If your queries sometimes filter on `a` alone and sometimes on
  `b` alone, two single-field indexes serve both patterns. A compound index on `(a, b)` only helps queries that start
  with `a`.

**Costs:**

- Larger index keys. Each entry stores values for all fields in the compound index.
- More storage. The combined key size grows with the number of fields.
- Longer build times. The background index build task processes all fields per document.

**Guidance:** Create compound indexes for query patterns you actually have. If you always query `status` and `region`
together, a compound index on `(status, region)` makes sense. Don't create compound indexes speculatively.

## Residual predicates

When a compound index matches only a prefix of the query's filters, the remaining filters become residual predicates.
These are evaluated as post-filters after the index scan produces candidate documents.

Example: with a compound index on `(a, b)` and a query `a = 1, b = 2, c = 3`:

- `a = 1, b = 2` is handled by the compound index scan.
- `c = 3` is a residual predicate evaluated against each candidate document.

Results are always correct. Residual predicates don't change what the query returns. They just aren't index-accelerated
for those fields. If `c` has its own single-field index, the query engine may use it separately.

## Leading prefix scans

A single equality, `$in` or range filter on the leading (first) field of a compound index is sufficient to activate a
compound index scan, even when no other fields are matched. When a single-field index exists for that field, the query engine
generally prefers it, unless a compound index can also satisfy SORTBY.

### Example: compound index on `(a, b)`

| Query filters   | Compound index used? | Why                                                    |
|-----------------|----------------------|--------------------------------------------------------|
| `a = 1`         | Yes                  | Equality on leading field scans the prefix             |
| `a = 1, c = 3`  | Yes                  | Equality scan on `a`; `c = 3` applied as residual      |
| `a $in [1, 2]`  | Yes                  | One equality scan on the prefix for each value         |
| `a >= 20`       | Yes                  | Range on leading field scans the index directly        |
| `a > 5, a < 30` | Yes                  | Bounded range on leading field                         |
| `a > 5, b = 2`  | Yes                  | Range scan on `a`; `b = 2` applied as residual filter  |
| `a > 3, b > 10` | Yes                  | Range scan on `a`; `b > 10` applied as residual filter |

When the leading field has a filter and subsequent fields also have filters, those subsequent filters become residual
predicates, evaluated against each candidate document after the index scan.

## Natural sort order

A compound index can provide natural sort order for SORTBY, eliminating in-memory sorting. The query engine determines
this as follows:

1. Fields with equality (`$eq`) filters have one value in every scanned entry, so they are already sorted. They are left
   out of the remaining steps, both as index fields and as SORTBY fields. A SORTBY that names only such fields always
   works, in any direction.
2. The SORTBY fields must follow the remaining index fields from the left, in the same order, and skip none. A SORTBY
   field that is not in the index fails this step.
3. Every SORTBY direction matches the direction of its index field, or every direction is the opposite. In the second
   case the engine reads the index backward. Mixed directions do not work.
4. With two or more SORTBY fields, the index must not contain a multi-key field. One SORTBY field can use an index
   with a multi-key field, but a query with no filter never uses such an index.
5. A `$in` filter runs one scan for each value, and the engine reads the scans in the order of the values. This gives
   the SORTBY order when the `$in` field is the first SORTBY field left after step 1, or when step 1 leaves no SORTBY
   field. Steps 2 and 3 then treat the `$in` field as an equality field. In every other query with SORTBY, the `$in`
   filter is not matched to the index and stays a residual filter. The same happens when the index has a multi-key
   field. A `$in` list with one value is a plain equality filter.

### Example: compound index on `(a, b, c)`, all fields ascending

| Query filters         | SORTBY                       | Index provides sort? | Why                                             |
|-----------------------|------------------------------|----------------------|-------------------------------------------------|
| `a = 1, b = 2`        | `c ASC`                      | Yes                  | EQ on a, b. First non-EQ field is c             |
| `a = 1, b >= 5`       | `b ASC`                      | Yes                  | EQ on a. First non-EQ field is b                |
| `a = 1, b >= 5`       | `c ASC`                      | No                   | First non-EQ field is b, not c                  |
| `a = 1`               | `b DESC`                     | Yes                  | EQ on a. The index is read backward             |
| `a = 1`               | `c ASC`                      | No                   | First non-EQ field is b, not c                  |
| none                  | `a ASC, b ASC`               | Yes                  | Sort fields follow the index from the left      |
| none                  | `a DESC, b DESC`             | Yes                  | All directions opposite, read backward          |
| none                  | `a ASC, b DESC`              | No                   | Mixed directions                                |
| none                  | `a ASC, c ASC`               | No                   | b is skipped                                    |
| none                  | `b ASC, c ASC`               | No                   | Sort fields do not start at a                   |
| none                  | `a ASC, b ASC, c ASC, d ASC` | No                   | d is not in the index                           |
| `a = 1`               | `b ASC, c ASC`               | Yes                  | EQ on a. Sort fields start at b                 |
| `a = 1`               | `a ASC, b ASC`               | Yes                  | EQ on a. Sort fields start at b                 |
| `a = 1`               | `a DESC`                     | Yes                  | Only EQ fields, direction does not matter       |
| `a $in [1, 2], b = 5` | `a ASC`                      | Yes                  | Scans run in the order of the a values          |
| `a = 1, b $in [5, 6]` | `a ASC, b ASC`               | Yes                  | EQ on a. Scans run in the order of the b values |
| `a $in [1, 2]`        | `b ASC`                      | No                   | a has two values, so b is not in order          |

When a compound index can satisfy SORTBY, the query engine may prefer it over a single-field index to avoid in-memory
sorting. A SORTBY with two or more fields always needs a compound index. See [SORTBY](sortby.md).

## Constraints

- **Minimum two fields.** A compound index must have at least two fields. A single-field compound index is just a
  single-field index. Use the regular index syntax instead.
- **Maximum 32 fields.** A compound index supports at most 32 fields.
- **At most one multi-key field.** A compound index allows at most one field with `multi_key` enabled. Multiple
  multi-key fields in the same compound index are rejected at creation time.
- **Unique combination.** With `unique: true`, the combination of all field values may appear in at most
  one document. The index is not sparse: missing fields are indexed as `null`, so only one document may
  omit all key fields. A unique compound index cannot contain a multi-key field.
- **No duplicate selectors.** Each field selector must appear exactly once within a compound index. Duplicate selectors
  are rejected.
- **Strict type matching.** Each field in a compound index has a declared BSON type. The same strict type matching rules
  apply as with single-field indexes. See [Strict Types](strict-types.md).
- **Unique names.** Index names must be unique across all indexes (single-field and compound) in the bucket.

When `BUCKET.UPDATE` modifies a document, a compound index is refreshed as a whole if any of its fields overlaps a
modified field path. The path overlap rules are the same as for single-field indexes.
See [Index maintenance on updates](single-field-index.md#index-maintenance-on-updates).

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

**Query: equality on both fields**, uses the full compound index:

```kronotop
127.0.0.1:5484> BUCKET.QUERY products '{
  "category": {"$eq": "electronics"},
  "price": {"$eq": 299.99}
}'
1# "cursor_id" => (integer) -1
2# "entries" => 1) {"_id": "69ce887e6597b10d87d13511", "category": "electronics", "price": 299.99, "name": "Headphones"}
```

**Query: equality + range**, uses the compound index with equality on `category` and range on `price`:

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

Returns the Headphones and Laptop documents.

**Query: filter on non-leading field only**, compound index not used:

```kronotop
127.0.0.1:5484> BUCKET.QUERY products '{"price": {"$gt": 20.0}}'
1# "cursor_id" => (integer) -1
2# "entries" =>
   1) {"_id": "69ce887e6597b10d87d13511", "category": "electronics", "price": 299.99, "name": "Headphones"}
   2) {"_id": "69ce88816597b10d87d13512", "category": "electronics", "price": 49.99, "name": "USB Cable"}
   3) {"_id": "69ce88886597b10d87d13514", "category": "electronics", "price": 999.99, "name": "Laptop"}
```

`price` is the second field in the compound index `(category, price)`. The prefix rule requires a predicate on
`category` first. Without it, the prefix walk stops immediately and the compound index cannot be used. This falls back
to a single-field index on `price` (if one exists) or a full scan.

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
