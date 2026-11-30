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

package com.kronotop.bucket.pipeline;

import com.apple.foundationdb.KeySelector;
import com.apple.foundationdb.KeyValue;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.async.AsyncIterable;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.Versionstamp;
import com.kronotop.bucket.Collation;
import com.kronotop.bucket.bql.ast.*;
import com.kronotop.bucket.index.IndexSelectionPolicy;
import com.kronotop.bucket.index.SingleFieldIndex;
import com.kronotop.bucket.index.SingleFieldIndexDefinition;
import com.kronotop.bucket.index.SortDirection;
import org.bson.BsonType;
import org.bson.types.ObjectId;

import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

public abstract class AbstractScanNode extends AbstractPipelineNode implements ScanNode {

    protected AbstractScanNode(int id) {
        super(id);
    }

    /**
     * Converts a raw FoundationDB Tuple element to the {@link BqlValue} subtype that matches the
     * BSON type declared in the index definition.
     *
     * <p>Index keys are structured as {@code BqlValue | Versionstamp}, and the value is at tuple
     * position 1. The conversion is needed because the FoundationDB Tuple layer has its own type
     * system. For example, it stores every integer as a long and Decimal128 as a string.
     *
     * <p>Type mappings that differ from the BSON type:
     * <ul>
     *   <li>{@code INT32}: FoundationDB stores it as a long, and it is narrowed to int here</li>
     *   <li>{@code DECIMAL128}: stored as a string in the Tuple layer, parsed to BigDecimal</li>
     *   <li>{@code OBJECT_ID}: stored as a 12-byte array, rebuilt as {@link ObjectIdVal}</li>
     *   <li>{@code BINARY}: becomes {@link VersionstampVal} when the value is a
     *       {@link Versionstamp} (primary _id index), otherwise {@link BinaryVal}</li>
     *   <li>{@code STRING}: becomes {@link BinaryVal} when the index has a collation,
     *       because the index stores the collation key bytes</li>
     *   <li>{@code NULL} or a {@code null} value: becomes {@link NullVal}</li>
     * </ul>
     *
     * @param value     the raw value extracted from tuple position 1 (may be {@code null})
     * @param bsonType  the BSON type from the index definition
     * @param collation the index collation, or {@code null} if the index has none
     * @return the typed BqlValue wrapper
     * @throws IllegalArgumentException if the BSON type is not supported for indexing
     * @see IndexScanNode
     */
    BqlValue createBqlValueFromIndexValue(Object value, BsonType bsonType, Collation collation) {
        if (Objects.isNull(value)) {
            return new NullVal();
        }
        return switch (bsonType) {
            case OBJECT_ID -> {
                if (value instanceof byte[] bytes) {
                    yield new ObjectIdVal(new ObjectId(bytes));
                }
                throw new IllegalArgumentException(
                        String.format(
                                "Invalid value for BSON type %s: expected byte[], but got %s",
                                bsonType,
                                value.getClass().getName()
                        )
                );
            }
            case STRING -> {
                if (collation != null && value instanceof byte[] bytes) {
                    yield new BinaryVal(bytes);
                }
                yield new StringVal((String) value);
            }
            case INT32 -> new Int32Val(((Long) value).intValue()); // Index stores INT32 as long
            case INT64 -> new Int64Val((Long) value);
            case DOUBLE -> new DoubleVal((Double) value);
            case BOOLEAN -> new BooleanVal((Boolean) value);
            case DATE_TIME -> new DateTimeVal((Long) value);
            case TIMESTAMP -> new TimestampVal((Long) value);
            case DECIMAL128 -> new Decimal128Val(new BigDecimal((String) value));
            case BINARY -> {
                if (value instanceof Versionstamp) {
                    yield new VersionstampVal((Versionstamp) value);
                } else {
                    yield new BinaryVal((byte[]) value);
                }
            }
            case NULL -> new NullVal();
            default -> throw new IllegalArgumentException("Unsupported BSON type for index value: " + bsonType);
        };
    }

    protected SingleFieldScanSetup setupSingleFieldScan(QueryContext ctx, SingleFieldIndexDefinition index) {
        ctx.setScannedIndexIsMultiKey(index.multiKey());

        SingleFieldIndex indexRecord = ctx.metadata().singleFieldIndexes().getIndex(index.selector(), IndexSelectionPolicy.READ);
        if (indexRecord == null) {
            throw new IllegalStateException("Index not found for selector: " + index.selector());
        }
        DirectorySubspace indexSubspace = indexRecord.subspace();
        ExecutionState state = ctx.getOrCreateExecutionState(id());

        boolean shouldReverse = getShouldReverse(ctx, index);
        state.setScanReversed(shouldReverse);

        return new SingleFieldScanSetup(indexSubspace, state, ctx.getParameters(), shouldReverse);
    }

    /**
     * Returns the selectors for the next page of this scan. The first call stores the scan range
     * in the execution state.
     *
     * @param ctx          the query context
     * @param state        the execution state of this node, with the scan direction already set
     * @param initialRange builds the selectors that cover the whole scan
     * @return the begin and end selectors for the next page
     */
    protected SelectorPair resolveSelectors(QueryContext ctx, ExecutionState state, Supplier<SelectorPair> initialRange) {
        if (state.getSelector() == null) {
            state.setSelector(initialRange.get());
        }
        return ctx.env().cursorManager().selectors(state);
    }

    protected AsyncIterable<KeyValue> getRange(Transaction tr, QueryContext ctx,
                                               KeySelector begin, KeySelector end, int limit, boolean reverse) {
        if (ctx.isSnapshotRead()) {
            return tr.snapshot().getRange(begin, end, limit, reverse);
        }
        return tr.getRange(begin, end, limit, reverse);
    }

    /**
     * Returns whether the scan of the given index reads its keys in reverse. Without a sort field
     * the query direction decides. With a sort field, only a scan of that field can be reversed,
     * and it is reversed when the query asks for the opposite of the index direction.
     */
    boolean getShouldReverse(QueryContext ctx, SingleFieldIndexDefinition index) {
        String sortByField = ctx.options().getSortByField();
        if (sortByField == null) {
            return ctx.options().isReverse();
        }
        if (!index.selector().equals(sortByField)) {
            return false;
        }
        return ctx.options().isReverse() != (index.sortDirection() == SortDirection.DESC);
    }

    public record SingleFieldScanSetup(DirectorySubspace indexSubspace, ExecutionState state,
                                List<BqlValue> parameters, boolean shouldReverse) {
    }
}