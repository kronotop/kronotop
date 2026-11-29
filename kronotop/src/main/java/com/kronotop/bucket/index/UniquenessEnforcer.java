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

import com.apple.foundationdb.directory.DirectorySubspace;
import com.kronotop.bucket.*;
import org.bson.BsonArray;
import org.bson.BsonDocument;
import org.bson.BsonNull;
import org.bson.BsonValue;

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Enqueues uniqueness checks for the writable unique indexes of a bucket, single field and compound.
 * One instance serves one INSERT or UPDATE command, which may write many documents. The checks go to
 * a shared {@link UniquenessChecker}, whose reads run in parallel and finish before the volume write,
 * so a violation never leaves appended bytes behind. FoundationDB reads do not see documents of the
 * same operation that are not written yet, so an in-memory set catches duplicates inside the batch.
 * The class is not thread-safe.
 */
public final class UniquenessEnforcer {
    private final BucketMetadata metadata;
    private final CollatorCache collatorCache;
    private final boolean strictTypes;
    // Every entry prefix includes its index subspace, so one set catches batch duplicates for all
    // unique indexes, single field and compound.
    private final Set<ByteBuffer> batchSeen = new HashSet<>();

    public UniquenessEnforcer(BucketMetadata metadata, CollatorCache collatorCache, boolean strictTypes) {
        this.metadata = metadata;
        this.collatorCache = collatorCache;
        this.strictTypes = strictTypes;
    }

    /**
     * Enqueues a uniqueness check for each writable unique index of the document.
     *
     * @param checker       the shared checker that collects the reads
     * @param objectIdBytes the ObjectId of the document as bytes, so the document does not match itself
     * @param document      the document to write
     * @throws DuplicateKeyException      if another document in this operation has the same value
     * @throws IndexTypeMismatchException if strict types are on and a value does not match the index type
     */
    public void enqueue(UniquenessChecker checker, byte[] objectIdBytes, BsonDocument document) {
        enqueue(checker, objectIdBytes,
                selector -> SelectorMatcher.match(selector, document),
                index -> CompoundIndexMaintainer.extractFieldValues(index, document, strictTypes));
    }

    /**
     * Same as {@link #enqueue(UniquenessChecker, byte[], BsonDocument)} for a serialized document. The
     * update path uses it.
     */
    public void enqueue(UniquenessChecker checker, byte[] objectIdBytes, ByteBuffer document) {
        enqueue(checker, objectIdBytes,
                selector -> SelectorMatcher.match(selector, document),
                index -> CompoundIndexMaintainer.extractFieldValues(index, document, strictTypes));
    }

    /**
     * Iterates the unique indexes for both {@code enqueue} overloads. The overloads differ only in how
     * they read a field value and the compound combinations, so they pass these in as functions.
     *
     * @param matcher   returns the raw value at the selector of a single field index
     * @param extractor returns the key combinations of a compound index
     */
    private void enqueue(UniquenessChecker checker, byte[] objectIdBytes,
                         Function<String, BsonValue> matcher,
                         Function<CompoundIndex, List<List<Object>>> extractor) {
        for (SingleFieldIndex index : metadata.singleFieldIndexes().getIndexes(IndexSelectionPolicy.WRITABLE)) {
            SingleFieldIndexDefinition definition = index.definition();
            if (!definition.unique() || PrimaryIndex.isPrimary(definition)) {
                continue;
            }
            processSingleField(checker, objectIdBytes, index, matcher.apply(definition.selector()));
        }
        for (CompoundIndex compoundIndex : metadata.compoundIndexes().getIndexes(IndexSelectionPolicy.WRITABLE)) {
            if (!compoundIndex.definition().unique()) {
                continue;
            }
            processCompound(checker, objectIdBytes, compoundIndex, extractor.apply(compoundIndex));
        }
    }

    private void processSingleField(UniquenessChecker checker, byte[] objectIdBytes, SingleFieldIndex index, BsonValue bsonValue) {
        SingleFieldIndexDefinition definition = index.definition();
        for (Object rawValue : indexedValues(definition, bsonValue)) {
            Object encoded = SingleFieldIndexMaintainer.encodeIndexValue(definition, metadata, rawValue, collatorCache);
            byte[] valuePrefix = SingleFieldIndexKeys.entryPrefix(index.subspace(), encoded);
            checkPrefix(checker, index.subspace(), valuePrefix, objectIdBytes,
                    () -> new DuplicateKeyException(definition.selector(), rawValue));
        }
    }

    private void processCompound(UniquenessChecker checker, byte[] objectIdBytes, CompoundIndex compoundIndex, List<List<Object>> combinations) {
        CompoundIndexDefinition definition = compoundIndex.definition();
        for (List<Object> fieldValues : combinations) {
            byte[] valuePrefix = CompoundIndexMaintainer.entryValuePrefix(compoundIndex, metadata, fieldValues, collatorCache);
            checkPrefix(checker, compoundIndex.subspace(), valuePrefix, objectIdBytes,
                    () -> new DuplicateKeyException(definition.name(), fieldValues));
        }
    }

    /**
     * Throws on a duplicate inside the batch, then enqueues the FoundationDB read that finds a
     * committed duplicate.
     */
    private void checkPrefix(UniquenessChecker checker, DirectorySubspace subspace, byte[] valuePrefix,
                             byte[] objectIdBytes, Supplier<DuplicateKeyException> violation) {
        if (!batchSeen.add(ByteBuffer.wrap(valuePrefix))) {
            throw violation.get();
        }
        checker.checkFieldValue(subspace, valuePrefix, objectIdBytes, violation);
    }

    /**
     * Returns the raw values that this document writes to a single field index, the same values as
     * {@code BucketInsertHandler.setSingleFieldIndexes}. An array gives one value per distinct element.
     * A missing field and an explicit null are both indexed as null and are checked like other values.
     */
    private Collection<Object> indexedValues(SingleFieldIndexDefinition definition, BsonValue bsonValue) {
        if (bsonValue instanceof BsonArray bsonArray) {
            return SingleFieldIndexMaintainer.extractMultikeyValues(definition, bsonArray, strictTypes).indexValues();
        }

        if (bsonValue == null || bsonValue.equals(BsonNull.VALUE)) {
            return java.util.Collections.singletonList(null);
        }

        Object value = BSONUtil.toObject(bsonValue, definition.bsonType());
        if (value == null) {
            // Type mismatch: in non-strict mode no entry is written, so there is nothing to check
            if (strictTypes) {
                throw new IndexTypeMismatchException(definition, bsonValue);
            }
            return List.of();
        }
        return List.of(value);
    }
}
