/*
 * Copyright (c) 2023-2026 Burak Sezer
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.kronotop.bucket.index;

import com.kronotop.bucket.Collation;
import com.kronotop.internal.UUIDUtil;

import java.util.List;
import java.util.UUID;

/**
 * Immutable definition of a compound index on multiple document fields.
 * <p>
 * {@code create} accepts 2 to 32 fields. A unique index cannot contain a multi-key field.
 *
 * @param id        unique identifier, a SipHash24 hash of a random UUID
 * @param name      index name, must be unique within a bucket
 * @param fields    ordered list of fields that make up the compound index
 * @param status    current operational status of the index
 * @param collation optional collation for locale-aware string ordering, null means inherit bucket-level or binary default
 * @param unique    if true, the combination of all field values must be unique across documents
 */
public record CompoundIndexDefinition(long id, String name, List<CompoundIndexField> fields,
                                      IndexStatus status, Collation collation,
                                      boolean unique) implements IndexDefinition {

    public CompoundIndexDefinition {
        fields = List.copyOf(fields);
        // Uniqueness reads assume a document contributes at most one entry per key combination. A
        // multi-key field would produce several entries per document, so it must never combine with
        // unique. Enforced in the canonical constructor, so no path (factory, direct construction,
        // deserialization) bypasses it.
        if (unique && fields.stream().anyMatch(CompoundIndexField::multiKey)) {
            throw new IllegalArgumentException("A unique index cannot be multi-key");
        }
    }

    /**
     * Creates a new compound index definition with a new unique ID.
     *
     * @param name   index name, must be unique within a bucket
     * @param fields ordered list of fields (2 to 32)
     * @param status initial index status
     * @return a new definition with the given attributes
     * @throws IllegalArgumentException if fewer than 2 or more than 32 fields are provided
     */
    public static CompoundIndexDefinition create(String name, List<CompoundIndexField> fields, IndexStatus status) {
        return create(name, fields, status, null);
    }

    public static CompoundIndexDefinition create(String name, List<CompoundIndexField> fields, IndexStatus status, Collation collation) {
        return create(name, fields, status, collation, false);
    }

    public static CompoundIndexDefinition create(String name, List<CompoundIndexField> fields, IndexStatus status, Collation collation, boolean unique) {
        if (fields.size() < 2) {
            throw new IllegalArgumentException("Compound index requires at least 2 fields, got " + fields.size());
        }
        if (fields.size() > 32) {
            throw new IllegalArgumentException("Compound index supports at most 32 fields, got " + fields.size());
        }
        UUID uuid = UUID.randomUUID();
        long id = UUIDUtil.hash(uuid).asLong();
        return new CompoundIndexDefinition(id, name, fields, status, collation, unique);
    }

    /**
     * Returns the index field with the given selector.
     *
     * @param selector the document field path in dot notation
     * @return the matching field
     * @throws IllegalStateException if the index has no field with this selector
     */
    public CompoundIndexField field(String selector) {
        for (CompoundIndexField field : fields) {
            if (field.selector().equals(selector)) {
                return field;
            }
        }
        throw new IllegalStateException("Selector '" + selector + "' not found in compound index '" + name + "'");
    }

    @Override
    public CompoundIndexDefinition updateStatus(IndexStatus status) {
        if (status != IndexStatus.DROPPED && status() == IndexStatus.DROPPED) {
            throw new IllegalStateException("Index '" + name + "' is already dropped and its status cannot be modified");
        }
        return new CompoundIndexDefinition(id, name, fields, status, collation, unique);
    }
}
