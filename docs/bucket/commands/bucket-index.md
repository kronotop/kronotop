---
title: "BUCKET.INDEX"
sidebar:
  order: 10
description: "Manages indexes on bucket fields."
---

Manages indexes on bucket fields. An index makes queries on its fields faster.

## Subcommands

| Subcommand | Description                                     |
|------------|-------------------------------------------------|
| `CREATE`   | Create a new index on one or more fields.       |
| `LIST`     | List all indexes on a bucket.                   |
| `DESCRIBE` | Get information about one index.                |
| `DROP`     | Drop an existing index.                         |
| `TASKS`    | List background maintenance tasks for an index. |
| `ANALYZE`  | Trigger index statistics analysis.              |

---

## BUCKET.INDEX CREATE

Creates one or more indexes on bucket fields.

### Syntax

```kronotop
BUCKET.INDEX CREATE <bucket> <schema> [NAMESPACE <path>]
```

### Arguments

| Argument    | Type   | Required | Description                                                                                                                                              |
|-------------|--------|----------|----------------------------------------------------------------------------------------------------------------------------------------------------------|
| `bucket`    | string | Yes      | Name of the target bucket. The bucket must already exist.                                                                                                |
| `schema`    | JSON   | Yes      | Index schema defining the fields to index.                                                                                                               |
| `NAMESPACE` | string | No       | Run this command in the given namespace instead of the session's current one. The namespace must exist. The session's current namespace does not change. |

### Index Schema Format

The schema is a JSON object. It can define single-field, compound and vector indexes in any combination:

```
{
  "<field>": { "bson_type": "<type>" [, "direction": "asc|desc"] [, "nulls": "first|last"] [, "multi_key": true] [, "unique": true] [, "name": "<name>"] [, "collation": <collation>] },
  "$compound": [ { "fields": [ { "selector": "<field>", "bson_type": "<type>" [, "direction": "asc|desc"] [, "nulls": "first|last"] [, "multi_key": true] }, ... ] [, "unique": true] [, "name": "<name>"] [, "collation": <collation>] } ]
}
```

#### Field selectors

Field selectors use dot notation to address nested fields inside documents. A selector walks into arrays on its own.
When it crosses an array, it checks each element separately.

| Selector       | Targets                                                    |
|----------------|------------------------------------------------------------|
| `name`         | Top-level field `name`.                                    |
| `address.city` | `city` inside the nested object `address`.                 |
| `tags`         | The `tags` field itself (use with `multi_key` for arrays). |
| `orders.total` | `total` inside each element of the `orders` array.         |

**Example document:**

```json
{
  "username": "alice",
  "address": { "city": "Istanbul", "zip": "34000" },
  "tags": ["admin", "editor"],
  "orders": [
    { "total": 120, "status": "shipped" },
    { "total": 45, "status": "pending" }
  ]
}
```

- Selector `address.city` reaches `"Istanbul"`.
- Selector `tags` with `multi_key: true` indexes each element (`"admin"`, `"editor"`) separately.
- Selector `orders.total` with `multi_key: true` indexes each order's total (`120`, `45`) separately.

#### Single-field indexes

Each top-level key other than `$compound` and `$vector` is a field selector. Its value holds the index properties:

```
{
  "<selector>": {
    "bson_type": "<type>",
    "direction": "asc" | "desc",
    "nulls": "first" | "last",
    "multi_key": true | false,
    "unique": true | false,
    "name": "<name>",
    "collation": <collation>
  }
}
```

| Property    | Type    | Required | Description                                                                                                                        |
|-------------|---------|----------|------------------------------------------------------------------------------------------------------------------------------------|
| `bson_type` | string  | Yes      | The BSON type of the field values. See [Supported BSON Types](#supported-bson-types).                                              |
| `direction` | string  | No       | Sort order of the index entries: `asc` or `desc`. Default: `asc`.                                                                  |
| `nulls`     | string  | No       | Where `null` and missing values are kept: `first` or `last`. Default: `first` for `asc`, `last` for `desc`.                        |
| `multi_key` | boolean | No       | When `true`, creates a multi-key index for array fields. Each array element generates a separate index entry. Default: `false`.    |
| `unique`    | boolean | No       | When `true`, rejects any document whose value on this field already exists. Cannot be combined with `multi_key`. Default: `false`. |
| `name`      | string  | No       | Custom name for the index. If omitted, a name is auto-generated from the selector and type.                                        |
| `collation` | object  | No       | Collation spec for locale-aware string ordering. Only valid for `string` type. See [Collation](../collation.md).                   |

#### Compound indexes

The `$compound` key holds an array of compound index definitions. Each definition specifies an ordered list of fields:

```
{
  "$compound": [
    {
      "fields": [
        {
          "selector": "<selector>",
          "bson_type": "<type>",
          "direction": "asc" | "desc",
          "nulls": "first" | "last",
          "multi_key": true | false
        },
        ...
      ],
      "unique": true | false,
      "name": "<name>",
      "collation": <collation>
    },
    ...
  ]
}
```

Each field in the `fields` array supports:

| Property    | Type    | Required | Description                                                                                                 |
|-------------|---------|----------|-------------------------------------------------------------------------------------------------------------|
| `selector`  | string  | Yes      | Dot-notation path to the field.                                                                             |
| `bson_type` | string  | Yes      | The BSON type of the field values. See [Supported BSON Types](#supported-bson-types).                       |
| `direction` | string  | No       | Sort order of this field in the index: `asc` or `desc`. Default: `asc`.                                     |
| `nulls`     | string  | No       | Where `null` and missing values are kept: `first` or `last`. Default: `first` for `asc`, `last` for `desc`. |
| `multi_key` | boolean | No       | When `true`, creates a multi-key index entry per array element. Default: `false`.                           |

The compound index definition also supports:

| Property    | Type    | Required | Description                                                                                                                                    |
|-------------|---------|----------|------------------------------------------------------------------------------------------------------------------------------------------------|
| `name`      | string  | No       | Custom name for the compound index. If omitted, a name is auto-generated.                                                                      |
| `unique`    | boolean | No       | When `true`, the combination of all field values must be unique across documents. Cannot be combined with a multi-key field. Default: `false`. |
| `collation` | object  | No       | Collation spec for locale-aware string ordering. Requires at least one `string` field. See [Collation](../collation.md).                       |

**Constraints:**

- A compound index must have at least two fields.
- A compound index supports at most 32 fields.
- At most one field can have `multi_key` enabled.
- A unique compound index cannot contain a multi-key field.
- Each field selector must appear exactly once within a compound index.

See [Compound Indexes](../compound-index.md) for detailed rules including the prefix rule and supported operators.

#### Vector indexes

The `$vector` key holds one vector index definition:

```
{
  "$vector": {
    "field": "<selector>",
    "dimensions": <integer>,
    "distance": "cosine" | "euclidean" | "dot_product",
    "name": "<name>"
  }
}
```

| Property     | Type    | Required | Description                                                                                                              |
|--------------|---------|----------|--------------------------------------------------------------------------------------------------------------------------|
| `field`      | string  | Yes      | Dot-notation path to the field that holds the vector.                                                                    |
| `dimensions` | integer | Yes      | Number of elements in each vector. Must be at least 1.                                                                   |
| `distance`   | string  | Yes      | Similarity function: `cosine`, `euclidean` or `dot_product`.                                                             |
| `name`       | string  | No       | Custom name for the vector index. If omitted, a name is auto-generated from the field, dimensions and distance function. |

Constraints:

- `$vector` takes a single object, so one schema defines at most one vector index.
- The bucket must have a single shard.
- A field can have at most one vector index.

See [Vector Indexes](../vector-index.md) for distance functions and search.

### Multi-key Index Behavior

A multi-key index is for array fields. It stores one entry for each array element, so a query matches a document when
any element meets the condition.

Limitations:

- Result order is undefined, because a document can have one index entry for each array element.
- A multi-key index can be much larger than a regular index, because each array element creates its own entry.
- Only array elements that match the `bson_type` of the index are indexed.

### Return Value

Returns `OK` on success.

### Errors

Bucket errors:

| Error Code           | Error message                        | Cause |
|----------------------|--------------------------------------|-------|
| `NOSUCHBUCKET`       | `No such bucket: '<bucket>'`         | -     |
| `BUCKETBEINGREMOVED` | `Bucket '<bucket>' is being removed` | -     |

Index errors:

| Error Code | Error message                                | Cause |
|------------|----------------------------------------------|-------|
| `ERR`      | `An index on field '<field>' already exists` | -     |
| `ERR`      | `Invalid index schema`                       | -     |
| `ERR`      | `Unknown BSON type: '<type>'`                | -     |
| `ERR`      | `Unknown sort direction: '<value>'`          | -     |
| `ERR`      | `Unknown null position: '<value>'`           | -     |
| `ERR`      | `A unique index cannot be multi-key`         | -     |

### Examples

**Create a single-field index:**

```kronotop
> BUCKET.INDEX CREATE users '{"username": {"bson_type": "string"}}'
OK
```

**Create multiple indexes at once:**

```kronotop
> BUCKET.INDEX CREATE users '{"age": {"bson_type": "int32"}, "email": {"bson_type": "string"}}'
OK
```

**Create an index with a custom name:**

```kronotop
> BUCKET.INDEX CREATE users '{"username": {"bson_type": "string", "name": "idx_username"}}'
OK
```

**Create a multi-key index for array fields:**

```kronotop
> BUCKET.INDEX CREATE products '{"tags": {"bson_type": "string", "multi_key": true}}'
OK
```

**Create a unique index:**

```kronotop
> BUCKET.INDEX CREATE users '{"email": {"bson_type": "string", "unique": true}}'
OK
```

**Create a descending index that keeps nulls first:**

```kronotop
> BUCKET.INDEX CREATE products '{"price": {"bson_type": "double", "direction": "desc", "nulls": "first"}}'
OK
```

**Index a nested field using dot notation:**

```kronotop
> BUCKET.INDEX CREATE users '{"address.city": {"bson_type": "string"}}'
OK
```

**Index elements inside an array of objects:**

```kronotop
> BUCKET.INDEX CREATE users '{"orders.total": {"bson_type": "int32", "multi_key": true}}'
OK
```

**Create a single-field index with collation:**

```kronotop
> BUCKET.INDEX CREATE users '{
  "username": {
    "bson_type": "string",
    "collation": {"locale": "tr", "strength": 2}
  }
}'
OK
```

**Create a compound index:**

```kronotop
> BUCKET.INDEX CREATE products '{
  "$compound": [{
    "name": "idx_cat_price",
    "fields": [
      {"selector": "category", "bson_type": "string"},
      {"selector": "price", "bson_type": "double"}
    ]
  }]
}'
OK
```

**Create a compound index with a descending field:**

```kronotop
> BUCKET.INDEX CREATE products '{
  "$compound": [{
    "fields": [
      {"selector": "category", "bson_type": "string"},
      {"selector": "price", "bson_type": "double", "direction": "desc"}
    ]
  }]
}'
OK
```

**Create a unique compound index:**

```kronotop
> BUCKET.INDEX CREATE users '{
  "$compound": [{
    "unique": true,
    "fields": [
      {"selector": "name", "bson_type": "string"},
      {"selector": "age", "bson_type": "int32"}
    ]
  }]
}'
OK
```

**Create a compound index with collation:**

```kronotop
> BUCKET.INDEX CREATE products '{
  "$compound": [{
    "fields": [
      {"selector": "category", "bson_type": "string"},
      {"selector": "price", "bson_type": "double"}
    ],
    "collation": {"locale": "en"}
  }]
}'
OK
```

**Create single-field and compound indexes together:**

```kronotop
> BUCKET.INDEX CREATE products '{
  "email": {"bson_type": "string"},
  "$compound": [{
    "fields": [
      {"selector": "status", "bson_type": "string"},
      {"selector": "region", "bson_type": "string"}
    ]
  }]
}'
OK
```

**Create a vector index:**

```kronotop
> BUCKET.INDEX CREATE products '{
  "$vector": {"field": "embedding", "dimensions": 3, "distance": "cosine"}
}'
OK
```

---

## BUCKET.INDEX LIST

Lists all indexes defined on a bucket.

### Syntax

```kronotop
BUCKET.INDEX LIST <bucket> [NAMESPACE <path>]
```

### Arguments

| Argument    | Type   | Required | Description                                                                                                                                              |
|-------------|--------|----------|----------------------------------------------------------------------------------------------------------------------------------------------------------|
| `bucket`    | string | Yes      | Name of the bucket.                                                                                                                                      |
| `NAMESPACE` | string | No       | Run this command in the given namespace instead of the session's current one. The namespace must exist. The session's current namespace does not change. |

### Return Value

Returns an array of index names.

### Errors

Bucket errors:

| Error Code           | Error message                        | Cause |
|----------------------|--------------------------------------|-------|
| `NOSUCHBUCKET`       | `No such bucket: '<bucket>'`         | -     |
| `BUCKETBEINGREMOVED` | `Bucket '<bucket>' is being removed` | -     |

### Examples

```kronotop
> BUCKET.INDEX LIST users
1) "primary-index"
2) "selector:username.bsonType:STRING"
3) "selector:age.bsonType:INT32"
```

---

## BUCKET.INDEX DESCRIBE

Gets information about one index.

### Syntax

```kronotop
BUCKET.INDEX DESCRIBE <bucket> <index> [NAMESPACE <path>]
```

### Arguments

| Argument    | Type   | Required | Description                                                                                                                                              |
|-------------|--------|----------|----------------------------------------------------------------------------------------------------------------------------------------------------------|
| `bucket`    | string | Yes      | Name of the bucket.                                                                                                                                      |
| `index`     | string | Yes      | Name of the index to describe.                                                                                                                           |
| `NAMESPACE` | string | No       | Run this command in the given namespace instead of the session's current one. The namespace must exist. The session's current namespace does not change. |

### Return Value

Returns a map. The fields depend on the index type.

**Single-field index** (`index_type` is `single_field`):

| Field        | Type    | Description                                                               |
|--------------|---------|---------------------------------------------------------------------------|
| `index_type` | string  | `single_field`.                                                           |
| `id`         | integer | Index identifier.                                                         |
| `selector`   | string  | The field selector the index is built on.                                 |
| `bson_type`  | string  | The BSON type of indexed values.                                          |
| `direction`  | string  | Sort order of the index entries: `ASC` or `DESC`.                         |
| `nulls`      | string  | Where `null` and missing values are kept: `FIRST` or `LAST`.              |
| `status`     | string  | Current index status. See [Index Lifecycle](../index.md#index-lifecycle). |
| `unique`     | boolean | Whether the index enforces value uniqueness.                              |
| `collation`  | map     | Collation configuration (see below). Empty when no collation is set.      |
| `statistics` | map     | Index statistics including `cardinality`.                                 |

**Compound index** (`index_type` is `compound`):

| Field        | Type    | Description                                                                                                   |
|--------------|---------|---------------------------------------------------------------------------------------------------------------|
| `index_type` | string  | `compound`.                                                                                                   |
| `id`         | integer | Index identifier.                                                                                             |
| `fields`     | array   | The indexed fields in index order. Each entry is a map with `selector`, `bson_type`, `direction` and `nulls`. |
| `status`     | string  | Current index status. See [Index Lifecycle](../index.md#index-lifecycle).                                     |
| `unique`     | boolean | Whether the index enforces value uniqueness.                                                                  |
| `collation`  | map     | Collation configuration (see below). Empty when no collation is set.                                          |
| `statistics` | map     | Index statistics including `cardinality`.                                                                     |

**Vector index** (`index_type` is `vector`):

| Field        | Type    | Description                                                               |
|--------------|---------|---------------------------------------------------------------------------|
| `index_type` | string  | `vector`.                                                                 |
| `id`         | integer | Index identifier.                                                         |
| `selector`   | string  | The field selector the index is built on.                                 |
| `dimensions` | integer | The vector length the index accepts.                                      |
| `distance`   | string  | The distance function of the index.                                       |
| `status`     | string  | Current index status. See [Index Lifecycle](../index.md#index-lifecycle). |
| `statistics` | map     | Index statistics including `cardinality`.                                 |

#### Collation sub-fields

| Field              | Type    | Description                                                                       |
|--------------------|---------|-----------------------------------------------------------------------------------|
| `locale`           | string  | ICU locale identifier (e.g., `"en"`, `"tr"`).                                     |
| `strength`         | integer | Comparison strength level (1-5).                                                  |
| `case_level`       | boolean | Whether to include case-level comparisons.                                        |
| `case_first`       | string  | Sort order of case differences (`"upper"`, `"lower"`, `"off"`).                   |
| `numeric_ordering` | boolean | Whether to compare numeric strings as numbers.                                    |
| `alternate`        | string  | Handling of variable-weight characters (`"non-ignorable"`, `"shifted"`).          |
| `backwards`        | boolean | Whether to reverse secondary-level comparisons (for French).                      |
| `normalization`    | boolean | Whether to perform Unicode normalization.                                         |
| `max_variable`     | string  | Which characters are ignorable when `alternate="shifted"` (`"punct"`, `"space"`). |

### Errors

Bucket errors:

| Error Code           | Error message                        | Cause |
|----------------------|--------------------------------------|-------|
| `NOSUCHBUCKET`       | `No such bucket: '<bucket>'`         | -     |
| `BUCKETBEINGREMOVED` | `Bucket '<bucket>' is being removed` | -     |

Index errors:

| Error Code    | Error message              | Cause |
|---------------|----------------------------|-------|
| `NOSUCHINDEX` | `No such index: '<index>'` | -     |

### Examples

```kronotop
> BUCKET.INDEX DESCRIBE products selector:price.bsonType:INT32
 1# "index_type" => "single_field"
 2# "id" => (integer) 7099490473468064747
 3# "selector" => "price"
 4# "bson_type" => "INT32"
 5# "direction" => "DESC"
 6# "nulls" => "LAST"
 7# "status" => "READY"
 8# "unique" => (false)
 9# "collation" => (empty map)
10# "statistics" =>
   1# "cardinality" => (integer) 7
```

**RESP2 clients**

RESP2 has no map and no boolean type. On a RESP2 connection the reply is a flat array where each field name is
followed by its value. `unique` and the collation flags are sent as `1` or `0`, and the nested `collation`,
`statistics` and compound `fields` entries become flat arrays too:

```kronotop
> BUCKET.INDEX DESCRIBE products selector:price.bsonType:INT32
 1) "index_type"
 2) "single_field"
 3) "id"
 4) (integer) 7099490473468064747
 5) "selector"
 6) "price"
 7) "bson_type"
 8) "INT32"
 9) "direction"
10) "DESC"
11) "nulls"
12) "LAST"
13) "status"
14) "READY"
15) "unique"
16) (integer) 0
17) "collation"
18) (empty array)
19) "statistics"
20) 1) "cardinality"
    2) (integer) 7
```

---

## BUCKET.INDEX DROP

Drops an existing index from a bucket.

### Syntax

```kronotop
BUCKET.INDEX DROP <bucket> <index> [NAMESPACE <path>]
```

### Arguments

| Argument    | Type   | Required | Description                                                                                                                                              |
|-------------|--------|----------|----------------------------------------------------------------------------------------------------------------------------------------------------------|
| `bucket`    | string | Yes      | Name of the bucket.                                                                                                                                      |
| `index`     | string | Yes      | Name of the index to drop.                                                                                                                               |
| `NAMESPACE` | string | No       | Run this command in the given namespace instead of the session's current one. The namespace must exist. The session's current namespace does not change. |

### Return Value

Returns `OK` on success. The server marks the index as `DROPPED` and creates a background task that removes the index
data.

### Errors

Bucket errors:

| Error Code           | Error message                        | Cause |
|----------------------|--------------------------------------|-------|
| `NOSUCHBUCKET`       | `No such bucket: '<bucket>'`         | -     |
| `BUCKETBEINGREMOVED` | `Bucket '<bucket>' is being removed` | -     |

Index errors:

| Error Code    | Error message                              | Cause |
|---------------|--------------------------------------------|-------|
| `NOSUCHINDEX` | `No such index: '<index>'`                 | -     |
| `ERR`         | `Cannot drop the primary index`            | -     |
| `ERR`         | `Index is already in the 'DROPPED' status` | -     |
| `ERR`         | `Index has active tasks`                   | -     |

### Examples

```kronotop
> BUCKET.INDEX DROP users "selector:username.bsonType:STRING"
OK
```

**Attempting to drop the primary index:**

```kronotop
> BUCKET.INDEX DROP users "primary-index"
(error) ERR Cannot drop the primary index
```

---

## BUCKET.INDEX TASKS

Lists background maintenance tasks associated with an index.

### Syntax

```kronotop
BUCKET.INDEX TASKS <bucket> <index> [NAMESPACE <path>]
```

### Arguments

| Argument    | Type   | Required | Description                                                                                                                                              |
|-------------|--------|----------|----------------------------------------------------------------------------------------------------------------------------------------------------------|
| `bucket`    | string | Yes      | Name of the bucket.                                                                                                                                      |
| `index`     | string | Yes      | Name of the index.                                                                                                                                       |
| `NAMESPACE` | string | No       | Run this command in the given namespace instead of the session's current one. The namespace must exist. The session's current namespace does not change. |

### Return Value

Returns a map where each key is a task ID and the value contains task details:

**For BUILD tasks:**

| Field    | Type   | Description                            |
|----------|--------|----------------------------------------|
| `kind`   | string | Task type (`BUILD`).                   |
| `cursor` | string | Current position in the build process. |
| `lower`  | string | Lower bound position.                  |
| `upper`  | string | Upper bound position.                  |
| `status` | string | Task status.                           |
| `error`  | string | Error message if failed.               |

**For DROP tasks:**

| Field    | Type   | Description              |
|----------|--------|--------------------------|
| `kind`   | string | Task type (`DROP`).      |
| `status` | string | Task status.             |
| `error`  | string | Error message if failed. |

**For BOUNDARY tasks:**

| Field    | Type   | Description              |
|----------|--------|--------------------------|
| `kind`   | string | Task type (`BOUNDARY`).  |
| `status` | string | Task status.             |
| `error`  | string | Error message if failed. |

**For ANALYZE tasks:**

| Field    | Type   | Description              |
|----------|--------|--------------------------|
| `kind`   | string | Task type (`ANALYZE`).   |
| `status` | string | Task status.             |
| `error`  | string | Error message if failed. |

### Errors

Bucket errors:

| Error Code           | Error message                        | Cause |
|----------------------|--------------------------------------|-------|
| `NOSUCHBUCKET`       | `No such bucket: '<bucket>'`         | -     |
| `BUCKETBEINGREMOVED` | `Bucket '<bucket>' is being removed` | -     |

### Examples

```kronotop
> BUCKET.INDEX TASKS users "selector:username.bsonType:STRING"
1# "5K8G4R000000000000000000" =>
   1# "kind" => "BUILD"
   2# "cursor" => "5K8G4R000000000000000500"
   3# "lower" => "0000000000000000000000000"
   4# "upper" => "5K8G4R000000000000001000"
   5# "status" => "RUNNING"
   6# "error" => ""
```

**RESP2 clients**

RESP2 has no map type. On a RESP2 connection the reply is a flat array where each task ID is followed by its
field list:

```kronotop
> BUCKET.INDEX TASKS users "selector:username.bsonType:STRING"
1) "5K8G4R000000000000000000"
2)  1) "kind"
    2) "BUILD"
    3) "cursor"
    4) "5K8G4R000000000000000500"
    5) "lower"
    6) "0000000000000000000000000"
    7) "upper"
    8) "5K8G4R000000000000001000"
    9) "status"
   10) "RUNNING"
   11) "error"
   12) ""
```

---

## BUCKET.INDEX ANALYZE

Starts a background task that computes statistics for an index. The query optimizer uses these statistics when it
plans a query.

### Syntax

```kronotop
BUCKET.INDEX ANALYZE <bucket> <index> [NAMESPACE <path>]
```

### Arguments

| Argument    | Type   | Required | Description                                                                                                                                              |
|-------------|--------|----------|----------------------------------------------------------------------------------------------------------------------------------------------------------|
| `bucket`    | string | Yes      | Name of the bucket.                                                                                                                                      |
| `index`     | string | Yes      | Name of the index to analyze.                                                                                                                            |
| `NAMESPACE` | string | No       | Run this command in the given namespace instead of the session's current one. The namespace must exist. The session's current namespace does not change. |

### Return Value

Returns `OK` on success.

### Errors

Bucket errors:

| Error Code           | Error message                        | Cause |
|----------------------|--------------------------------------|-------|
| `NOSUCHBUCKET`       | `No such bucket: '<bucket>'`         | -     |
| `BUCKETBEINGREMOVED` | `Bucket '<bucket>' is being removed` | -     |

Index errors:

| Error Code    | Error message                                                          | Cause |
|---------------|------------------------------------------------------------------------|-------|
| `NOSUCHINDEX` | `No such index: '<index>'`                                             | -     |
| `ERR`         | `An analyze task already exists`                                       | -     |
| `ERR`         | `Cannot analyze index: index is not in READY state (current=<status>)` | -     |

### Examples

```kronotop
> BUCKET.INDEX ANALYZE users "selector:username.bsonType:STRING"
OK
```

## Errors

Argument errors:

| Error Code | Error message                                        | Cause |
|------------|------------------------------------------------------|-------|
| `ERR`      | `Unknown subcommand: '<subcommand>'`                 | -     |
| `ERR`      | `Unknown argument: '<keyword>'`                      | -     |
| `ERR`      | `NAMESPACE argument must be followed by a namespace` | -     |

Namespace errors:

| Error Code              | Error message                         | Cause |
|-------------------------|---------------------------------------|-------|
| `NOSUCHNAMESPACE`       | `No such namespace: '<path>'`         | -     |
| `NAMESPACEBEINGREMOVED` | `Namespace '<path>' is being removed` | -     |

## Index status

An index is always in one of these states:

| Status     | Description                                                      |
|------------|------------------------------------------------------------------|
| `WAITING`  | Index is created but background building has not started yet.    |
| `BUILDING` | Index is being built by a background task.                       |
| `READY`    | Index is fully built and available for queries.                  |
| `DROPPED`  | Index is marked for deletion; background cleanup is in progress. |
| `FAILED`   | Index building failed due to an error.                           |

---

## Supported BSON Types

The following BSON types can be indexed:

| Type         | Description                                                           |
|--------------|-----------------------------------------------------------------------|
| `string`     | UTF-8 string values.                                                  |
| `int32`      | 32-bit signed integers.                                               |
| `int64`      | 64-bit signed integers.                                               |
| `double`     | 64-bit IEEE 754 floating point.                                       |
| `boolean`    | Boolean values (`true` / `false`).                                    |
| `datetime`   | UTC datetime (milliseconds since Unix epoch).                         |
| `timestamp`  | Internal timestamp type.                                              |
| `binary`     | Binary data.                                                          |
| `objectid`   | ObjectId values.                                                      |
| `decimal128` | 128-bit decimal floating point. Not yet fully supported for indexing. |

---
