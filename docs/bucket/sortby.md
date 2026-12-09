---
title: "Sorting"
description: "SORTBY controls the ordering of documents returned by BUCKET.QUERY and BUCKET.UPDATE."
---

`SORTBY` controls the ordering of documents returned by `BUCKET.QUERY` and `BUCKET.UPDATE`. It accepts one or more
fields, each followed by a direction (`ASC` or `DESC`). A comma separates the fields. `BUCKET.DELETE` does not support
`SORTBY`.

```kronotop
BUCKET.QUERY users '{}' SORTBY age ASC BATCH 10
BUCKET.QUERY users '{}' SORTBY status ASC, age DESC BATCH 10
```

With one field, `SORTBY` requires an index on the sort field. With two or more fields, it requires a compound index
(see [Sorting by More Than One Field](#sorting-by-more-than-one-field)). The index provides natural ordering. FoundationDB stores index entries in
sorted key order, so iterating through the index returns documents in the requested order without any in-memory sorting.

If no suitable index exists, the query is rejected at planning time with an actionable error message.

## How SORTBY Works

When the SORTBY fields have a matching index and the optimizer selects it, the index itself provides the sort order.

- The index is read forward or backward, whichever gives the requested order. `ASC` and `DESC` both work on any
  index, whatever its own [sort order](single-field-index.md#sort-order-and-null-position) is.
- The cursor checkpoint tracks the position in the index, so each `BUCKET.ADVANCE` call picks up where the previous
  batch ended.
- **Global ordering is guaranteed.** Documents across all batches form a single, consistently sorted sequence.

Example: `age` is indexed.

```kronotop
127.0.0.1:5484> BUCKET.QUERY users '{}' SORTBY age ASC BATCH 3
1# "cursor_id" => (integer) 2
2# "entries" =>
   1) {"_id": "69ce80c76597b10d87d134ff", "age": 20}
   2) {"_id": "69ce80c76597b10d87d13500", "age": 25}
   3) {"_id": "69ce80c76597b10d87d13501", "age": 30}
```

Pagination via `BUCKET.ADVANCE`:

```kronotop
127.0.0.1:5484> BUCKET.ADVANCE QUERY 2
1# "cursor_id" => (integer) 2
2# "entries" =>
   1) {"_id": "69ce80c76597b10d87d13502", "age": 35}
   2) {"_id": "69ce80c76597b10d87d13503", "age": 40}
   3) {"_id": "69ce80c76597b10d87d13504", "age": 45}
```

Every batch continues in strict ascending order.

## Collation

`SORTBY` ordering is determined by the collation used when the index was built. The index stores string values as ICU4J
collation keys in FoundationDB, so the physical key order already encodes the locale-aware sort order.

The query-level `COLLATION` argument does **not** affect `SORTBY` ordering. It applies to filter predicate evaluation,
but it cannot change the order in which the index returns documents. That order is fixed at index creation time.

If the query specifies a collation that differs from the index's collation, the query is rejected at planning time:

```kronotop
127.0.0.1:5484> BUCKET.QUERY users '{}' SORTBY name ASC COLLATION '{
  "locale": "fr"
}'
(error) ERR Query cannot be executed: SORTBY 'name' cannot use the existing index because its collation does not match the query collation. Hint: use a collation that matches the index on 'name'
```

To sort strings under a specific locale, create the index with that collation and issue queries without a conflicting
`COLLATION` override:

```kronotop
> BUCKET.INDEX CREATE users '{
  "name": {
    "bson_type": "string",
    "collation": {"locale": "tr", "strength": 1}
  }
}'
> BUCKET.QUERY users '{}' SORTBY name ASC
```

## Compound Index Support

`SORTBY` works with compound indexes. All compound index fields **before** the sort field must use equality (`EQ`)
filters. A range filter on the sort field itself is fine, because the index keeps the sort order inside the scanned
range. A range filter on a field before the sort field breaks the order.

Example: compound index on `(status, age)`.

```kronotop
BUCKET.INDEX CREATE users '{
  "$compound": [{
    "fields": [
      {"selector": "status", "bson_type": "string"},
      {"selector": "age", "bson_type": "int32"}
    ]
  }]
}'
```

Wait for a while for the index setup, then run these queries:

```kronotop
-- EQ on 'status', SORTBY on 'age' -> works
BUCKET.QUERY users '{"status": "active"}' SORTBY age ASC BATCH 10

-- EQ on 'status', range on 'age', SORTBY on 'age' -> works
BUCKET.QUERY users '{"status": "active", "age": {"$gt": 5, "$lt": 100}}' SORTBY age ASC BATCH 10

-- Range on 'status', SORTBY on 'age' -> rejected
BUCKET.QUERY users '{"status": {"$gt": "a"}}' SORTBY age ASC BATCH 10
(error) ERR Query cannot be executed: SORTBY 'age' cannot be executed because a range filter on 'status' breaks compound index ordering. Hint: use an equality filter on 'status'
```

The last query is rejected because the range filter on `status` (a prefix field) breaks the ordering of `age` within the
compound index. A `$in` filter with two or more values on a prefix field breaks it in the same way, because the index
orders `age` only within one `status` value (see [$in](#in)). For the rules on two or more sort fields, see
[Sorting by More Than One Field](#sorting-by-more-than-one-field).

## Sorting by More Than One Field

With two or more fields, `SORTBY` orders documents by the first field. A later field decides the order only when all
earlier fields are equal.

Only a compound index can provide this order, and the index must meet three rules:

- The sort fields follow the index fields from the left, in the same order, and skip none. An index field with an
  equality filter in the query does not count, because every scanned entry has the same value in it. A sort field that
  is not in the index fails this rule.
- Every sort direction matches the direction of its index field, or every sort direction is the opposite. In the
  second case the engine reads the index backward. Mixed directions are rejected.
- The index has no multi-key field. A multi-key field stores one entry for each array element, so the same document
  can appear more than once in the index.

Example: a compound index on `status` ascending and `age` descending.

```kronotop
BUCKET.INDEX CREATE users '{
  "$compound": [{
    "fields": [
      {"selector": "status", "bson_type": "string"},
      {"selector": "age", "bson_type": "int32", "direction": "desc"}
    ]
  }]
}'
```

Insert six users. Each `status` value appears three times, with a different `age`:

```kronotop
127.0.0.1:5484> BUCKET.INSERT users DOCS '{"country": "TR", "status": "pending", "age": 19}' '{"country": "DE", "status": "active", "age": 25}' '{"country": "TR", "status": "pending", "age": 33}' '{"country": "TR", "status": "active", "age": 40}' '{"country": "DE", "status": "active", "age": 31}' '{"country": "TR", "status": "pending", "age": 27}'
1) "69ce80c76597b10d87d13500"
2) "69ce80c76597b10d87d13501"
3) "69ce80c76597b10d87d13502"
4) "69ce80c76597b10d87d13503"
5) "69ce80c76597b10d87d13504"
6) "69ce80c76597b10d87d13505"
```

Sort by `status` ascending, then by `age` descending:

```kronotop
127.0.0.1:5484> BUCKET.QUERY users '{}' SORTBY status ASC, age DESC BATCH 4
1# "cursor_id" => (integer) 1
2# "entries" =>
   1) {"_id": "69ce80c76597b10d87d13503", "country": "TR", "status": "active", "age": 40}
   2) {"_id": "69ce80c76597b10d87d13504", "country": "DE", "status": "active", "age": 31}
   3) {"_id": "69ce80c76597b10d87d13501", "country": "DE", "status": "active", "age": 25}
   4) {"_id": "69ce80c76597b10d87d13502", "country": "TR", "status": "pending", "age": 33}
```

The three `active` users come first, from the oldest to the youngest. The next batch continues inside `pending` in the
same order:

```kronotop
127.0.0.1:5484> BUCKET.ADVANCE QUERY 1
1# "cursor_id" => (integer) -1
2# "entries" =>
   1) {"_id": "69ce80c76597b10d87d13505", "country": "TR", "status": "pending", "age": 27}
   2) {"_id": "69ce80c76597b10d87d13500", "country": "TR", "status": "pending", "age": 19}
```

With this index:

| SORTBY                 | Works? | Why                                             |
|------------------------|--------|-------------------------------------------------|
| `status ASC, age DESC` | Yes    | Same directions as the index                    |
| `status DESC, age ASC` | Yes    | Opposite directions, the index is read backward |
| `status ASC, age ASC`  | No     | Mixed directions                                |
| `age DESC, status ASC` | No     | The sort fields do not start at `status`        |

An equality filter removes its field from the rule. Add a compound index on `country`, `status` and `age`, all
ascending:

```kronotop
BUCKET.INDEX CREATE users '{
  "$compound": [{
    "fields": [
      {"selector": "country", "bson_type": "string"},
      {"selector": "status", "bson_type": "string"},
      {"selector": "age", "bson_type": "int32"}
    ]
  }]
}'
```

The sort fields skip `country`, but the query still works. The equality filter gives `country` one value in every
scanned entry:

```kronotop
127.0.0.1:5484> BUCKET.QUERY users '{"country": "TR"}' SORTBY status ASC, age ASC BATCH 10
1# "cursor_id" => (integer) -1
2# "entries" =>
   1) {"_id": "69ce80c76597b10d87d13503", "country": "TR", "status": "active", "age": 40}
   2) {"_id": "69ce80c76597b10d87d13500", "country": "TR", "status": "pending", "age": 19}
   3) {"_id": "69ce80c76597b10d87d13505", "country": "TR", "status": "pending", "age": 27}
   4) {"_id": "69ce80c76597b10d87d13502", "country": "TR", "status": "pending", "age": 33}
```

The comma may stand alone or touch a field. `status ASC, age DESC`, `status ASC ,age DESC` and `status ASC,age DESC`
are the same.

## Filter and Sort on Separate Single-Field Indexes

When the filter field and the sort field have separate single-field indexes, the query is rejected. The execution plan
uses the filter-field index, which does not provide ordering on the sort field.

```kronotop
BUCKET.QUERY users '{"status": "active"}' SORTBY age ASC BATCH 10
```

If `status` and `age` each have their own single-field index, this query fails. Create a compound index on
`(status, age)` instead. The compound index provides both filtering on the prefix field and natural ordering on the sort
field.

## Validation Errors

When `SORTBY` cannot be satisfied, the planner rejects the query with an actionable error message:

### No index on the sort field

The sort field has no index, so the engine cannot provide ordered results.

```kronotop
127.0.0.1:5484> BUCKET.QUERY users '{}' SORTBY score ASC
(error) ERR Query cannot be executed: SORTBY 'score' requires an index that provides natural ordering. Hint: create an index on 'score'
```

### Compound index range prefix conflict

A compound index contains the sort field, but a range filter on a preceding field breaks the trailing-field ordering.

```kronotop
BUCKET.QUERY users '{"status": {"$gt": "a"}}' SORTBY age ASC
```

Compound index on `(status, age)`. The range on `status` breaks `age` ordering. The planner returns:

```kronotop
127.0.0.1:5484> BUCKET.QUERY users '{"status": {"$gt": "a"}}' SORTBY age ASC
(error) ERR Query cannot be executed: SORTBY 'age' cannot be executed because a range filter on 'status' breaks compound index ordering. Hint: use an equality filter on 'status'
```

To fix it, change the range filter on the prefix field to an equality filter. A single-field index on the sort field
does not help, because the filter does not use that index.

### No compound index for two or more sort fields

No compound index provides the order of the sort fields. The hint names the index to create. Fields with an equality
filter come first in the hint.

```kronotop
127.0.0.1:5484> BUCKET.QUERY users '{}' SORTBY status ASC, age DESC
(error) ERR Query cannot be executed: SORTBY 'status ASC, age DESC' requires a compound index that provides this ordering. Hint: create a compound index on (status ASC, age DESC)
```

## Negation, Set and Logical Operators

`$ne`, `$nin`, `$in`, `$or`, and `$nor` interact with `SORTBY` differently depending on whether the operator targets
the same field as the sort field.

### $ne and $nin

`$ne` produces a single index scan that skips the excluded value. `$nin` becomes an AND of not-equal scans, which
collapses to a single index scan with residual NE predicates. In both cases, the index scan iterates in order and
filters out excluded values. Ordering is preserved.

```kronotop
-- 'age' is indexed
BUCKET.QUERY users '{"age": {"$ne": 25}}' SORTBY age ASC BATCH 10
BUCKET.QUERY users '{"age": {"$nin": [20, 40]}}' SORTBY age ASC BATCH 10
```

Both queries scan the `age` index in ascending order and skip excluded values. Global sort ordering is guaranteed.

`$ne` and `$nin` on a **different** field than the sort field are rejected, unless a compound index provides the order
(see [Equality prefix on a compound index](#equality-prefix-on-a-compound-index)):

```kronotop
127.0.0.1:5484> BUCKET.QUERY users '{
  "role": {"$nin": ["admin", "editor"]}
}' SORTBY age ASC
(error) ERR Query cannot be executed: SORTBY 'age' cannot be used because the query's execution plan does not provide natural ordering on this field. Hint: use a filter that scans the index on 'age', or equality filters on the other fields with a compound index that ends with 'age'
```

### $in

`$in` on the **same** indexed field as the sort field produces globally sorted results. The engine executes individual
EQ scans sequentially in value order. Each scan returns entries for a single value, and scans are ordered by value. This
avoids scanning the entire index.

```kronotop
-- 'age' is indexed
BUCKET.QUERY users '{"age": {"$in": [30, 10, 50]}}' SORTBY age ASC BATCH 10
```

The engine executes EQ scans in order: first `age = 10`, then `age = 30`, then `age = 50`. Each scan is exhausted before
the next begins. Pagination across value boundaries is handled correctly. A `BUCKET.ADVANCE` call may resume mid-value
or cross into the next value.

`$in` works the same way on a compound index. The engine runs one scan for each value and reads the scans in value
order. For the queries that get the SORTBY order this way, see
[Natural sort order](compound-index.md#natural-sort-order).

```kronotop
-- compound index on (status, age)
BUCKET.QUERY users '{"status": {"$in": ["pending", "active"]}}' SORTBY status ASC, age ASC BATCH 10
BUCKET.QUERY users '{"status": "active", "age": {"$in": [30, 10, 50]}}' SORTBY status ASC, age ASC BATCH 10
```

The first query returns the `active` users in `age` order, then the `pending` users in `age` order. In the second
query every scanned entry has `status = "active"`, so `age` is the field that decides the order. The engine scans
`age = 10`, then `age = 30`, then `age = 50`.

`$in` on a **different** field than the sort field is rejected, unless a compound index provides the order
(see [Equality prefix on a compound index](#equality-prefix-on-a-compound-index)):

```kronotop
127.0.0.1:5484> BUCKET.QUERY users '{
  "name": {"$in": ["Alice", "Bob"]}
}' SORTBY age ASC
(error) ERR Query cannot be executed: SORTBY 'age' cannot be used because the query's execution plan does not provide natural ordering on this field. Hint: use a filter that scans the index on 'age', or equality filters on the other fields with a compound index that ends with 'age'
```

### Equality prefix on a compound index

When the query has equality filters on the compound index fields before the sort field, the compound index provides the
order. `$ne`, `$nin` and `$in` on other fields then only remove documents, and the query is accepted.

```kronotop
-- compound index on (status, age)
BUCKET.QUERY users '{"status": "active", "role": {"$nin": ["admin", "editor"]}}' SORTBY age ASC BATCH 10
```

The index returns the `active` users in `age` order, and the `role` filter skips `admin` and `editor`.

### $or

A `$or` whose branches are single equality filters on the same field works like `$in` on that field. The field needs
a single-field index, or it must be the leading field of a compound index.

```kronotop
-- 'age' is indexed
BUCKET.QUERY users '{"$or": [{"age": 30}, {"age": 10}]}' SORTBY age ASC BATCH 10
```

The engine scans `age = 10` first, then `age = 30`.

Any other `$or` is merged without order and cannot satisfy `SORTBY` on its own. This includes branches that hold a
second filter, even when that filter has the same value in every branch:

```kronotop
-- compound index on (status, age) -> rejected
BUCKET.QUERY users '{"$or": [{"status": "active", "age": 10}, {"status": "active", "age": 30}]}' SORTBY age ASC
```

Write such a query with `$in`:

```kronotop
BUCKET.QUERY users '{"status": "active", "age": {"$in": [10, 30]}}' SORTBY age ASC
```

### $nor

`$nor` desugars to `$not($or(...))`. Negation always produces a full scan with a residual predicate. The full scan
iterates by `_id`, not by the sort field. `SORTBY` is rejected:

```kronotop
127.0.0.1:5484> BUCKET.QUERY users '{
  "$nor": [{"age": 10}, {"age": 30}]
}' SORTBY age ASC
(error) ERR Query cannot be executed: SORTBY 'age' cannot be used because the query's execution plan does not provide natural ordering on this field. Hint: use a filter that scans the index on 'age', or equality filters on the other fields with a compound index that ends with 'age'
```

## Pagination

The cursor checkpoint stores the position in the index. Each advance resumes from the exact key where the previous batch
stopped. The combined result of all batches is identical to sorting the full result set.

```kronotop
-- 'created_at' is indexed
127.0.0.1:5484> BUCKET.QUERY events '{}' SORTBY created_at DESC BATCH 5
1# "cursor_id" => (integer) 3
2# "entries" =>
   1) {"_id": "69ce82626597b10d87d1350f", "created_at": {"$date": "2025-12-05T00:00:00Z"}}
   2) {"_id": "69ce82626597b10d87d1350e", "created_at": {"$date": "2025-12-04T00:00:00Z"}}
   3) {"_id": "69ce82626597b10d87d1350d", "created_at": {"$date": "2025-12-03T00:00:00Z"}}
   4) {"_id": "69ce82626597b10d87d1350c", "created_at": {"$date": "2025-12-02T00:00:00Z"}}
   5) {"_id": "69ce82626597b10d87d1350b", "created_at": {"$date": "2025-12-01T00:00:00Z"}}
```

```kronotop
127.0.0.1:5484> BUCKET.ADVANCE QUERY 3
1# "cursor_id" => (integer) 3
2# "entries" =>
   1) {"_id": "69ce82626597b10d87d1350a", "created_at": {"$date": "2025-11-30T00:00:00Z"}}
   2) {"_id": "69ce82626597b10d87d13509", "created_at": {"$date": "2025-11-29T00:00:00Z"}}
   3) {"_id": "69ce82626597b10d87d13508", "created_at": {"$date": "2025-11-28T00:00:00Z"}}
   4) {"_id": "69ce82626597b10d87d13507", "created_at": {"$date": "2025-11-27T00:00:00Z"}}
   5) {"_id": "69ce82626597b10d87d13506", "created_at": {"$date": "2025-11-26T00:00:00Z"}}
```

## Sorting by `_id`

The primary index on `_id` is always `READY`, so `SORTBY _id ASC|DESC` works without creating any additional indexes.
Since ObjectId values encode a timestamp in their leading bytes, sorting by `_id` produces approximate insertion-order
results.

```kronotop
BUCKET.QUERY users '{}' SORTBY _id ASC BATCH 10
```

This is useful for scanning documents in the order they were inserted, or for fetching the most recently inserted
documents with `DESC`.

## Null and Missing Field Handling

When a document is missing the `SORTBY` field, or the field is explicitly `null`, the document is sorted as a null.
Where the nulls appear depends on the null position of the index that provides the sort order:

- Sorting in the index's own direction keeps the null position of the index.
- Sorting in the opposite direction flips it.

With the default null positions, nulls sort **first** in `ASC` order and **last** in `DESC` order. An index created
with a different `nulls` value reverses this. For example, an ascending index with `"nulls": "last"` puts nulls
**last** in `ASC` order and **first** in `DESC` order. See
[Sort order and null position](single-field-index.md#sort-order-and-null-position).

See [type-bracketing.md](type-bracketing.md) for the full type order and comparison rules.

## Plan Cache Interaction

The SORTBY fields, their directions and their order are part of the plan cache key. Two queries with the same filter
but a different SORTBY produce different cache entries, because the sort fields and directions decide which index the
physical planner selects and in which direction it reads the index.

```kronotop
-- These produce separate cache entries:
BUCKET.QUERY users '{}' SORTBY age ASC
BUCKET.QUERY users '{}' SORTBY name ASC
BUCKET.QUERY users '{}' SORTBY status ASC, age DESC
BUCKET.QUERY users '{}' SORTBY age DESC, status ASC
```

See [plan-cache.md](plan-cache.md) for details on cache keys, TTL, and eviction.

## Best Practices

- **Create indexes on fields you sort by.** `SORTBY` requires an index. Without one, the query is rejected.
- **Use `BUCKET.EXPLAIN`** to verify which index the optimizer selected.
- **Keep compound index prefix fields as EQ filters** when you need to sort on a trailing field in the compound index.
- **Create a compound index for each multi-field sort order you use.** Its fields and directions must match the sort
  fields, or all be the opposite.
