---
title: "BUCKET.UPDATE"
sidebar:
  order: 5
description: "Updates documents in a bucket that match a filter expression."
---

Updates documents in a bucket that match a filter expression.

## Syntax

```kronotop
BUCKET.UPDATE <bucket> <query> <update> [SORTBY <field> <ASC|DESC> [, <field> <ASC|DESC> ...]] [BATCH <n>] [LIMIT <n>] [COLLATION <spec>] [NAMESPACE <path>] [CLOSE]
```

## Arguments

Keyword names are not case-sensitive, and each keyword can appear at most once.

| Argument    | Type               | Required | Description                                                                                                                                                                                                                                                                                  |
|-------------|--------------------|----------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `bucket`    | string             | Yes      | Name of the bucket to update.                                                                                                                                                                                                                                                                |
| `query`     | JSON or BSON       | Yes      | Filter expression to match documents. Use `{}` to match all documents.                                                                                                                                                                                                                       |
| `update`    | JSON or BSON       | Yes      | Update document with update operators. Cannot be empty.                                                                                                                                                                                                                                      |
| `SORTBY`    | string + direction | No       | Process documents in sorted order by one or more fields. Each field is followed by `ASC` or `DESC`, and a comma separates the fields. See [SORTBY](../sortby.md).                                                                                                                            |
| `BATCH`     | integer            | No       | Maximum number of documents to update per batch. Must be non-negative. It does not cap the total number of results, use `LIMIT` for that. Use `BUCKET.ADVANCE` to get the next batch.                                                                                                        |
| `LIMIT`     | integer            | No       | Maximum total number of documents the cursor updates across the first call and all `BUCKET.ADVANCE` calls. Must be non-negative. `0` means no limit (default). When the limit is reached, the response carries `cursor_id` `-1` and the cursor is removed. An upsert counts as one document. |
| `COLLATION` | JSON               | No       | Query-level collation spec for locale-aware string comparison. Overrides index collation for this query.                                                                                                                                                                                     |
| `NAMESPACE` | string             | No       | Run this command in the given namespace instead of the session's current one. The namespace must exist. The session's current namespace does not change. A cursor opened this way stays in that namespace for `BUCKET.ADVANCE`.                                                              |
| `CLOSE`     | flag               | No       | Close the cursor when the command returns. The command updates the first batch and the response carries `cursor_id` `-1`. Takes no value.                                                                                                                                                    |

## Return Value

The command returns a cursor ID and an array of ObjectIds for updated documents. The format depends on the protocol
version.

An ObjectId is a 12-byte unique identifier. The encoding format of returned ObjectIds depends on the session's
`object_id_format` setting:

| Format  | Response Type | Description                               |
|---------|---------------|-------------------------------------------|
| `hex`   | String        | 24-character hex-encoded string (default) |
| `bytes` | Binary        | Raw 12-byte array                         |

To change the format:

```kronotop
SESSION.ATTRIBUTE SET object_id_format hex
SESSION.ATTRIBUTE SET object_id_format bytes
```

**RESP3 (map format):**

```kronotop
1# "cursor_id" => (integer) <cursor-id>
2# "object_ids" =>  1) "6835a1c0e4b0f72a3c000001"
                    2) "6835a1c0e4b0f72a3c000002"
                    ...
```

**RESP2 (array format):**

```kronotop
1) (integer) <cursor-id>
2) 1) "6835a1c0e4b0f72a3c000001"
   2) "6835a1c0e4b0f72a3c000002"
   ...
```

When no documents match the filter, the `object_ids` array is empty.

The `object_ids` array contains only the documents that were actually modified. A matched document whose update would
leave its content unchanged is not modified and does not appear in `object_ids`.

**Auto-commit mode (default):**

The update is committed immediately.

**Transaction mode (within BEGIN/COMMIT):**

The update is not committed until `COMMIT` is called. Use `ROLLBACK` to cancel the update operation.

## Update Operators

The `update` argument accepts a JSON or BSON document containing one or more of the following operators:

**`$set`**: Sets field values on matched documents.

```kronotop
'{"$set": {"status": "active", "version": 2}}'
```

The `_id` field is immutable and cannot be modified with `$set`.

**`$unset`**: Removes fields from matched documents. Accepts either an array of field names or a document with field
names as keys:

```kronotop
'{"$unset": ["temporary_field", "deprecated_field"]}'
'{"$unset": {"temporary_field": 1, "deprecated_field": 1}}'
```

**`array_filters`**: Applies conditional updates to array elements using positional operators. Each filter is a document
with an identifier and a condition.

Supported filter operators: `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin`, `$all`, `$size`, `$exists`.

```kronotop
'{"$set": {"grades.$[elem].score": 100}, "array_filters": [{"elem": {"$gte": 8}}]}'
```

Positional operators target array elements. If the target field is missing or is not an array, the document
is left unchanged.

**`upsert`**: Boolean. When `true`, inserts a new document if no documents match the filter. Positional operators cannot
be used with upsert.

```kronotop
'{"$set": {"status": "active"}, "upsert": true}'
```

After an update, all indexes whose selectors overlap the modified field paths are synchronized with the new document
content.

## Pagination

When using `BATCH`, use the cursor ID with `BUCKET.ADVANCE` to update more matching documents:

```kronotop
BUCKET.ADVANCE UPDATE <cursor-id>
```

Each call updates the next batch of documents up to the batch size. The call that reaches the end of the matching
documents returns `cursor_id` `-1` and removes the cursor from the session. If the filter matches fewer documents
than the batch size, the first call already returns `-1`.

`BATCH` caps a single call, `LIMIT` caps the whole cursor. Each call updates at most the smaller of `BATCH` and the
remaining `LIMIT`. The call that reaches the limit returns `cursor_id` `-1` and removes the cursor from the session.
There is no need to call `BUCKET.CLOSE` on it. A document inserted by `upsert` counts as one toward the limit.

When one batch is enough, send the command with `CLOSE`. The command updates the first batch, returns `cursor_id`
`-1`, and leaves no cursor in the session.

## Routing

The command must be sent to the primary of at least one shard assigned to the bucket. Any other member, including a
standby, rejects the request with a redirect to the primary. Use `BUCKET.LOCATE` to find it.

## Errors

Argument errors:

| Error Code | Error message                                                                  | Cause                                                                |
|------------|--------------------------------------------------------------------------------|----------------------------------------------------------------------|
| `ERR`      | `Update argument cannot be empty`                                              | -                                                                    |
| `ERR`      | `Update document cannot be an empty document`                                  | -                                                                    |
| `ERR`      | `BATCH argument must be followed by a non-negative integer`                    | -                                                                    |
| `ERR`      | `LIMIT argument must be followed by a non-negative integer`                    | -                                                                    |
| `ERR`      | `Unknown sort direction: '<value>'`                                            | The `SORTBY` direction is not `ASC` or `DESC`.                       |
| `ERR`      | `SORTBY argument must be followed by a field name and direction (ASC or DESC)` | A `SORTBY` field has no direction, or a comma has no field after it. |
| `ERR`      | `Unknown argument: '<keyword>'`                                                | -                                                                    |
| `ERR`      | `Duplicate argument: '<keyword>'`                                              | -                                                                    |
| `ERR`      | `NAMESPACE argument must be followed by a namespace`                           | -                                                                    |

Namespace errors:

| Error Code              | Error message                         | Cause |
|-------------------------|---------------------------------------|-------|
| `NOSUCHNAMESPACE`       | `No such namespace: '<path>'`         | -     |
| `NAMESPACEBEINGREMOVED` | `Namespace '<path>' is being removed` | -     |

Bucket errors:

| Error Code           | Error message                        | Cause                                                                                                    |
|----------------------|--------------------------------------|----------------------------------------------------------------------------------------------------------|
| `NOSUCHBUCKET`       | `No such bucket: '<bucket>'`         | -                                                                                                        |
| `BUCKETBEINGREMOVED` | `Bucket '<bucket>' is being removed` | -                                                                                                        |
| `REJECT`             | `<shardId> <host>:<port>`            | This member is not the primary of any of the bucket's shards. The message carries the primary's address. |
| `DUPLICATEKEY`       | `Duplicate key: _id '<hex>'`         | A duplicate `_id` was found during upsert.                                                               |

Index errors:

| Error Code            | Error message                                                                                                         | Cause                                                                                           |
|-----------------------|-----------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------|
| `INDEXTYPE_MISMATCH`  | `Index type mismatch: index '<index>' expects '<type>', but selector '<selector>' matched a value of type '<actual>'` | -                                                                                               |
| `VECTORINDEXNOTREADY` | `Vector index '<namespace>/<bucket>/<indexId>' is not ready yet`                                                      | The vector index is still being built or recovered. Retry after the background build completes. |

## Examples

**Update with $set:**

```kronotop
BUCKET.UPDATE users '{"status": "pending"}' '{"$set": {"status": "active"}}'
```

**Update with $unset:**

```kronotop
BUCKET.UPDATE users '{"age": {"$gt": 30}}' '{"$unset": ["temporary_field", "deprecated_field"]}'
```

**Update with $set and $unset:**

```kronotop
BUCKET.UPDATE users '{}' '{"$set": {"version": 2}, "$unset": ["old_field"]}'
```

**Update with array_filters:**

```kronotop
BUCKET.UPDATE students '{}' '{"$set": {"grades.$[elem].passed": true}, "array_filters": [{"elem": {"$gte": 60}}]}'
```

**Update with upsert:**

```kronotop
BUCKET.UPDATE users '{"username": "alice"}' '{"$set": {"username": "alice", "status": "active"}, "upsert": true}'
```

**Update with sorting:**

```kronotop
BUCKET.UPDATE users '{"status": "pending"}' '{"$set": {"status": "active"}}' SORTBY created_at ASC
```

**Update with sorting by more than one field:**

```kronotop
BUCKET.UPDATE users '{"status": "pending"}' '{"$set": {"status": "active"}}' SORTBY priority DESC, created_at ASC BATCH 50
```

Updates the pending users with the highest `priority` first, and the oldest first when `priority` is equal. With the
`status` equality filter, this needs a compound index on `status`, `priority` descending and `created_at` ascending. See
[Sorting by More Than One Field](../sortby.md#sorting-by-more-than-one-field).

**Update with a batch size:**

```kronotop
BUCKET.UPDATE users '{"status": "pending"}' '{"$set": {"status": "active"}}' BATCH 50
```

**Update with a total limit:**

```kronotop
BUCKET.UPDATE users '{"status": "pending"}' '{"$set": {"status": "active"}}' BATCH 50 LIMIT 120
```

Updates at most 120 documents in total. The first two calls update 50 each, the third updates 20 and returns
`cursor_id` `-1`.

**Update that closes its cursor:**

```kronotop
> BUCKET.UPDATE users '{"status": "pending"}' '{"$set": {"status": "active"}}' BATCH 50 CLOSE
1# "cursor_id" => (integer) -1
2# "object_ids" => ... (first 50 updated)
```

**Update with collation:**

```kronotop
BUCKET.UPDATE users '{"name": "alice"}' '{"$set": {"verified": true}}' COLLATION '{"locale": "en", "strength": 2}'
```

Updates documents matching `"alice"` using case-insensitive English collation.

**Batch update with pagination:**

```kronotop
> BUCKET.UPDATE users '{"status": "pending"}' '{"$set": {"status": "active"}}' BATCH 100
1# "cursor_id" => (integer) 1
2# "object_ids" =>... (first 100 updated)

> BUCKET.ADVANCE UPDATE 1
1# "cursor_id" => (integer) 1
2# "object_ids" => ... (next 100 updated)
```

**Batch update with a limit:**

```kronotop
> BUCKET.UPDATE users '{"status": "pending"}' '{"$set": {"status": "active"}}' BATCH 2 LIMIT 3
1# "cursor_id" => (integer) 2
2# "object_ids" => ... (2 updated)

> BUCKET.ADVANCE UPDATE 2
1# "cursor_id" => (integer) -1
2# "object_ids" => ... (1 updated)

> BUCKET.ADVANCE UPDATE 2
(error) ERR No such cursor: '2'
```

**Update within a transaction:**

```kronotop
BEGIN
BUCKET.UPDATE users '{"status": "pending"}' '{"$set": {"status": "active"}}'
COMMIT
```
