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
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.ByteArrayUtil;
import com.apple.foundationdb.tuple.Tuple;
import com.kronotop.KronotopException;
import com.kronotop.bucket.Collation;
import com.kronotop.bucket.CollatorCache;
import com.kronotop.bucket.NumericWidening;
import com.kronotop.bucket.bql.ast.*;
import com.kronotop.bucket.index.SortDirection;
import com.kronotop.bucket.index.IndexMaintainer;
import com.kronotop.bucket.index.IndexSubspaceMagic;
import com.kronotop.bucket.index.PrimaryIndex;
import com.kronotop.bucket.index.SingleFieldIndexDefinition;
import com.kronotop.bucket.index.SingleFieldIndexKeys;
import com.kronotop.bucket.planner.Operator;
import org.bson.*;
import org.bson.types.Decimal128;
import org.bson.types.ObjectId;

import java.util.List;

/**
 * Calculates the FoundationDB {@link KeySelector} pairs for full scans, single predicate index scans
 * and range scans. Secondary index keys are {@code (ENTRIES, value, objectId)} and primary (_id) index
 * keys are {@code (ENTRIES, objectId)}. With a cursor state, the scan resumes after the last processed
 * position: a forward scan moves the begin selector, a reverse scan moves the end selector, and the
 * other selector stays the same.
 */
class SelectorCalculator {
    private static final CursorManager cursorManager = new CursorManager();

    /**
     * Returns the begin and end selectors for the given scan context.
     *
     * @param context the scan context with the predicate and cursor state
     * @return the begin and end selectors
     * @throws KronotopException if the context type is not supported
     */
    static SelectorPair calculate(ScanContext context) {
        return switch (context) {
            case FullScanContext ctx -> calculateFullScanSelectors(ctx);
            case IndexScanContext ctx -> calculateIndexScanSelectors(ctx);
            case RangeScanContext ctx -> calculateRangeScanSelectors(ctx);
            default -> throw new KronotopException("Unknown context type");
        };
    }

    /**
     * Returns the selectors for a range scan. A new scan uses the predicate bounds, and a continuation
     * resumes from the cursor position.
     *
     * @param ctx the range scan context with the bounds, direction and cursor state
     * @return the begin and end selectors
     */
    private static SelectorPair calculateRangeScanSelectors(RangeScanContext ctx) {
        if (ctx.state().isEmpty()) {
            return constructRangeScanSelectors(
                    ctx.indexSubspace(),
                    ctx.predicate(),
                    ctx.getParameters(),
                    ctx.index(),
                    ctx.collation(),
                    ctx.collatorCache()
            );
        }
        return createContinuationSelectors(
                ctx.state(),
                ctx.nodeId(),
                ctx.getSortDirection(),
                ctx.indexSubspace(),
                ctx.isReverse(),
                ctx.index()
        );
    }

    /**
     * Returns the cursor key: {@code (ENTRIES, objectId)} for the primary index and
     * {@code (ENTRIES, value, objectId)} for a secondary index.
     */
    private static byte[] buildCursorKey(DirectorySubspace indexSubspace, SingleFieldIndexDefinition definition, Object indexValue, ObjectId objectId) {
        if (PrimaryIndex.isPrimary(definition)) {
            // For the primary index, indexValue is the ObjectId
            return indexSubspace.pack(Tuple.from(IndexSubspaceMagic.ENTRIES.getValue(), indexValue));
        }
        return SingleFieldIndexKeys.entryKey(indexSubspace, indexValue, objectId.toByteArray());
    }

    /**
     * Returns the selectors that resume a scan from the cursor position. A reverse scan moves the end
     * selector and a forward scan moves the begin selector. The other selector stays the same.
     */
    private static SelectorPair createContinuationSelectors(
            ExecutionState state,
            int nodeId,
            SortDirection sortDirection,
            DirectorySubspace indexSubspace,
            boolean isReverse,
            SingleFieldIndexDefinition definition
    ) {
        CursorManager.CursorPosition position = cursorManager.getLastProcessedPosition(state, nodeId, sortDirection);
        Object indexValue = extractIndexValueFromBqlValue(position.indexValue());
        byte[] cursorKeyBytes = buildCursorKey(indexSubspace, definition, indexValue, position.objectId());

        if (isReverse) {
            return new SelectorPair(state.getSelector().begin(), KeySelector.firstGreaterOrEqual(cursorKeyBytes));
        }
        return new SelectorPair(KeySelector.firstGreaterThan(cursorKeyBytes), state.getSelector().end());
    }

    /**
     * Returns the selectors for a scan over the whole index. A forward continuation resumes from the
     * lower bound of the cursor state, and a reverse continuation resumes from the upper bound.
     *
     * @param ctx the full scan context with the direction and cursor state
     * @return the begin and end selectors
     */
    private static SelectorPair calculateFullScanSelectors(FullScanContext ctx) {
        byte[] basePrefix = SingleFieldIndexKeys.entriesPrefix(ctx.indexSubspace());
        KeySelector beginSelector;
        KeySelector endSelector;

        boolean isReverse = ctx.isReverse();
        boolean isInitialScan = ctx.state().isEmpty();

        if (isReverse) {
            // Reverse scan: runs from the last entry back to the first
            beginSelector = KeySelector.firstGreaterOrEqual(basePrefix);

            if (isInitialScan) {
                endSelector = KeySelector.firstGreaterOrEqual(createIndexEntriesBoundary(ctx.indexSubspace()));
            } else {
                if (ctx.state().getUpper() != null) {
                    endSelector = cursorManager.createSelectorFromBound(ctx.indexSubspace(), ctx.state().getUpper());
                } else {
                    endSelector = KeySelector.firstGreaterOrEqual(createIndexEntriesBoundary(ctx.indexSubspace()));
                }
            }
        } else {
            // Forward scan: runs from the first entry to the last
            beginSelector = isInitialScan
                    ? KeySelector.firstGreaterOrEqual(basePrefix)
                    : cursorManager.createSelectorFromBound(ctx.indexSubspace(), ctx.state().getLower());

            endSelector = KeySelector.firstGreaterOrEqual(createIndexEntriesBoundary(ctx.indexSubspace()));
        }

        return new SelectorPair(beginSelector, endSelector);
    }

    /**
     * Returns the selectors for an index scan with one predicate. A new scan uses the operator and
     * operand, and a continuation resumes from the cursor position with the original filter bound. NE
     * scans the whole index and filters the results.
     *
     * @param ctx the index scan context with the predicate, direction and cursor state
     * @return the begin and end selectors
     */
    private static SelectorPair calculateIndexScanSelectors(IndexScanContext ctx) {
        if (ctx.state().isEmpty()) {
            BqlValue resolvedOperand = ctx.predicate().operand().resolve(ctx.getParameters());
            return constructSelectorsForIndexScan(
                    ctx.indexSubspace(),
                    ctx.predicate().op(),
                    resolvedOperand,
                    ctx.index(),
                    ctx.collation(),
                    ctx.collatorCache());
        }
        return createContinuationSelectors(
                ctx.state(),
                ctx.nodeId(),
                ctx.getSortDirection(),
                ctx.indexSubspace(),
                ctx.isReverse(),
                ctx.index()
        );
    }

    /**
     * Returns the selectors for a new index scan over {@code (ENTRIES, value, objectId)} keys.
     *
     * @param indexSubspace the index subspace
     * @param operator      the comparison operator: EQ, GT, GTE, LT, LTE or NE
     * @param operand       the BqlValue to compare against
     * @param definition    the index definition
     * @param collation     the index collation, or {@code null} if the index has none
     * @param collatorCache the collator cache that builds the collation key of the operand
     * @return the begin and end selectors
     * @throws UnsupportedOperationException if the operator cannot be used in an index scan
     */
    private static SelectorPair constructSelectorsForIndexScan(DirectorySubspace indexSubspace, Operator operator, Object operand,
                                                               SingleFieldIndexDefinition definition, Collation collation, CollatorCache collatorCache) {
        Object indexValue = extractIndexValueFromBqlValue((BqlValue) operand, definition.bsonType());
        indexValue = IndexMaintainer.applyCollation(indexValue, collation, collatorCache);
        byte[] indexKey = SingleFieldIndexKeys.entryPrefix(indexSubspace, indexValue);

        return switch (operator) {
            case EQ -> {
                // EQ: scan every key that starts with (ENTRIES, value)
                KeySelector begin = KeySelector.firstGreaterOrEqual(indexKey);
                byte[] endKey = ByteArrayUtil.strinc(indexKey);
                KeySelector end = KeySelector.firstGreaterOrEqual(endKey);
                yield new SelectorPair(begin, end);
            }
            case GT -> {
                // GT: start after the last entry with this value
                byte[] endKey = ByteArrayUtil.strinc(indexKey);
                KeySelector begin = KeySelector.firstGreaterOrEqual(endKey);
                KeySelector end = KeySelector.firstGreaterOrEqual(createIndexEntriesBoundary(indexSubspace));
                yield new SelectorPair(begin, end);
            }
            case GTE -> {
                // GTE: start at the first entry with this value, end after the last index entry
                KeySelector begin = KeySelector.firstGreaterOrEqual(indexKey);
                KeySelector end = KeySelector.firstGreaterOrEqual(createIndexEntriesBoundary(indexSubspace));
                yield new SelectorPair(begin, end);
            }
            case LT -> {
                // LT: start at the first index entry, end before the first entry with this value
                KeySelector begin = KeySelector.firstGreaterOrEqual(SingleFieldIndexKeys.entriesPrefix(indexSubspace));
                KeySelector end = KeySelector.firstGreaterOrEqual(indexKey);
                yield new SelectorPair(begin, end);
            }
            case LTE -> {
                // LTE: start at the first index entry, end after the last entry with this value
                KeySelector begin = KeySelector.firstGreaterOrEqual(SingleFieldIndexKeys.entriesPrefix(indexSubspace));
                byte[] endKey = ByteArrayUtil.strinc(indexKey);
                KeySelector end = KeySelector.firstGreaterOrEqual(endKey);
                yield new SelectorPair(begin, end);
            }
            case NE -> {
                // NE needs two ranges, so scan the whole index and filter
                KeySelector begin = KeySelector.firstGreaterOrEqual(SingleFieldIndexKeys.entriesPrefix(indexSubspace));
                KeySelector end = KeySelector.firstGreaterOrEqual(createIndexEntriesBoundary(indexSubspace));
                yield new SelectorPair(begin, end);
            }
            default -> throw new UnsupportedOperationException("Index scan not supported for operator: " + operator);
        };
    }

    /**
     * Returns the first key after all index entries.
     */
    private static byte[] createIndexEntriesBoundary(DirectorySubspace indexSubspace) {
        byte[] prefix = SingleFieldIndexKeys.entriesPrefix(indexSubspace);
        return ByteArrayUtil.strinc(prefix);
    }

    /**
     * Converts a BqlValue to the Java object stored in index keys. Int32Val, DateTimeVal and
     * TimestampVal become Long, Decimal128Val becomes BigDecimal, ObjectIdVal becomes its 12 bytes and
     * NullVal becomes null. Other values keep their type.
     *
     * @param bqlValue the BQL value
     * @return the Java object for the index key
     * @throws IllegalArgumentException if the BqlValue type cannot be indexed
     */
    static Object extractIndexValueFromBqlValue(BqlValue bqlValue) {
        return switch (bqlValue) {
            case StringVal stringVal -> stringVal.value();
            case Int32Val int32Val -> (long) int32Val.value(); // INT32 is stored as long in the index
            case Int64Val int64Val -> int64Val.value();
            case DoubleVal doubleVal -> doubleVal.value();
            case BooleanVal booleanVal -> booleanVal.value();
            case DateTimeVal dateTimeVal -> dateTimeVal.value();
            case TimestampVal timestampVal -> timestampVal.value();
            case Decimal128Val decimal128Val -> decimal128Val.value();
            case BinaryVal binaryVal -> binaryVal.value();
            case ObjectIdVal objectIdVal -> objectIdVal.value().toByteArray();
            case NullVal ignored -> null;
            default ->
                    throw new IllegalArgumentException("Unsupported BqlValue type for index: " + bqlValue.getClass().getSimpleName());
        };
    }

    /**
     * Converts a BqlValue to the Java object stored in index keys and widens numbers losslessly to the
     * index field type. The packed tuple then matches the bytes written when the index was built.
     *
     * @param bqlValue   the BQL value
     * @param targetType the BSON type of the index field
     * @return the Java object for the index key
     */
    static Object extractIndexValueFromBqlValue(BqlValue bqlValue, BsonType targetType) {
        BsonValue bsonValue = bqlValueToBsonValue(bqlValue);
        if (bsonValue != null && NumericWidening.isNumericBsonType(bsonValue.getBsonType())) {
            Object widened = NumericWidening.widenValue(bsonValue, targetType);
            if (widened != null) {
                return widened;
            }
        }
        return extractIndexValueFromBqlValue(bqlValue);
    }

    private static BsonValue bqlValueToBsonValue(BqlValue bqlValue) {
        return switch (bqlValue) {
            case Int32Val(int v) -> new BsonInt32(v);
            case Int64Val(long v) -> new BsonInt64(v);
            case DoubleVal(double v) -> new BsonDouble(v);
            case Decimal128Val(java.math.BigDecimal v) -> new BsonDecimal128(new Decimal128(v));
            default -> null;
        };
    }

    /**
     * Returns the selectors for a new range scan. Both bounds are optional, and each one is inclusive
     * or exclusive:
     * <ul>
     *   <li>Inclusive lower bound: {@code firstGreaterOrEqual(lowerKey)}</li>
     *   <li>Exclusive lower bound: {@code firstGreaterThan(strinc(lowerKey))}</li>
     *   <li>Inclusive upper bound: {@code firstGreaterOrEqual(strinc(upperKey))}, so every entry with that value is in the range</li>
     *   <li>Exclusive upper bound: {@code firstGreaterOrEqual(upperKey)}, so no entry with that value is in the range</li>
     *   <li>Without a lower bound the scan starts at the first index entry. Without an upper bound it ends after the last one.</li>
     * </ul>
     *
     * @param indexSubspace the index subspace
     * @param predicate     the range scan predicate with the bounds and their inclusion flags
     * @param parameters    the parameters that resolve Param operands
     * @param index         the index definition
     * @param collation     the index collation, or {@code null} if the index has none
     * @param collatorCache the collator cache that builds the collation keys of the bounds
     * @return the begin and end selectors
     */
    private static SelectorPair constructRangeScanSelectors(DirectorySubspace indexSubspace, RangeScanPredicate predicate,
                                                            List<BqlValue> parameters, SingleFieldIndexDefinition index,
                                                            Collation collation, CollatorCache collatorCache) {
        KeySelector beginSelector;
        KeySelector endSelector;

        BqlValue lowerBound = predicate.resolveLowerBound(parameters);
        BqlValue upperBound = predicate.resolveUpperBound(parameters);

        // Lower bound
        if (lowerBound != null) {
            Object lowerIndexValue = extractIndexValueFromBqlValue(lowerBound, index.bsonType());
            lowerIndexValue = IndexMaintainer.applyCollation(lowerIndexValue, collation, collatorCache);
            byte[] lowerKey = SingleFieldIndexKeys.entryPrefix(indexSubspace, lowerIndexValue);

            if (predicate.includeLower()) {
                beginSelector = KeySelector.firstGreaterOrEqual(lowerKey);
            } else {
                byte[] endKey = ByteArrayUtil.strinc(lowerKey);
                beginSelector = KeySelector.firstGreaterThan(endKey);
            }
        } else {
            beginSelector = KeySelector.firstGreaterOrEqual(SingleFieldIndexKeys.entriesPrefix(indexSubspace));
        }

        // Upper bound
        if (upperBound != null) {
            Object upperIndexValue = extractIndexValueFromBqlValue(upperBound, index.bsonType());
            upperIndexValue = IndexMaintainer.applyCollation(upperIndexValue, collation, collatorCache);
            byte[] upperKey = SingleFieldIndexKeys.entryPrefix(indexSubspace, upperIndexValue);

            if (predicate.includeUpper()) {
                // Inclusive: end after the last entry with this value, same as LTE
                byte[] endKey = ByteArrayUtil.strinc(upperKey);
                endSelector = KeySelector.firstGreaterOrEqual(endKey);
            } else {
                // Exclusive: end before the first entry with this value
                endSelector = KeySelector.firstGreaterOrEqual(upperKey);
            }
        } else {
            endSelector = KeySelector.firstGreaterOrEqual(createIndexEntriesBoundary(indexSubspace));
        }

        return new SelectorPair(beginSelector, endSelector);
    }
}
