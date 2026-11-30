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
import com.kronotop.KronotopException;
import com.kronotop.bucket.Collation;
import com.kronotop.bucket.CollatorCache;
import com.kronotop.bucket.NumericWidening;
import com.kronotop.bucket.bql.ast.BinaryVal;
import com.kronotop.bucket.bql.ast.BooleanVal;
import com.kronotop.bucket.bql.ast.BqlValue;
import com.kronotop.bucket.bql.ast.DateTimeVal;
import com.kronotop.bucket.bql.ast.Decimal128Val;
import com.kronotop.bucket.bql.ast.DoubleVal;
import com.kronotop.bucket.bql.ast.Int32Val;
import com.kronotop.bucket.bql.ast.Int64Val;
import com.kronotop.bucket.bql.ast.NullVal;
import com.kronotop.bucket.bql.ast.ObjectIdVal;
import com.kronotop.bucket.bql.ast.StringVal;
import com.kronotop.bucket.bql.ast.TimestampVal;
import com.kronotop.bucket.index.CompoundIndexField;
import com.kronotop.bucket.index.CompoundIndexKeys;
import com.kronotop.bucket.index.IndexKeys;
import com.kronotop.bucket.index.IndexValueCodec;
import com.kronotop.bucket.index.NullPosition;
import com.kronotop.bucket.index.SingleFieldIndexDefinition;
import com.kronotop.bucket.index.SingleFieldIndexKeys;
import com.kronotop.bucket.index.SortDirection;
import com.kronotop.bucket.pipeline.CompoundIndexScanNode.CompoundIndexScanFilter;
import com.kronotop.bucket.planner.Operator;
import org.bson.BsonDecimal128;
import org.bson.BsonDouble;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonType;
import org.bson.BsonValue;
import org.bson.types.Decimal128;

import java.util.ArrayList;
import java.util.List;

/**
 * Calculates the FoundationDB {@link KeySelector} pair that covers a whole scan. It supports full
 * scans, single predicate index scans, range scans and compound index scans. Secondary index keys
 * are {@code (ENTRIES, value, objectId)}, primary (_id) index keys are {@code (ENTRIES, objectId)}
 * and compound index keys are {@code (ENTRIES, val1, ..., valN, objectId)}. {@link CursorManager}
 * resumes a scan inside the range that this class returns.
 */
class SelectorCalculator {

    /**
     * Returns the begin and end selectors that cover the whole scan of the given context.
     *
     * @param context the scan context with the predicate
     * @return the begin and end selectors
     * @throws KronotopException if the context type is not supported
     */
    static SelectorPair calculate(ScanContext context) {
        return switch (context) {
            case FullScanContext ctx -> calculateFullScanSelectors(ctx);
            case IndexScanContext ctx -> calculateIndexScanSelectors(ctx);
            case RangeScanContext ctx -> calculateRangeScanSelectors(ctx);
            case CompoundScanContext ctx -> calculateCompoundScanSelectors(ctx);
            default -> throw new KronotopException("Unknown context type");
        };
    }

    /**
     * Returns the selectors for a range scan, built from the predicate bounds.
     *
     * @param ctx the range scan context with the bounds
     * @return the begin and end selectors
     */
    private static SelectorPair calculateRangeScanSelectors(RangeScanContext ctx) {
        return constructRangeScanSelectors(
                ctx.indexSubspace(),
                ctx.predicate(),
                ctx.getParameters(),
                ctx.index(),
                ctx.collation(),
                ctx.collatorCache()
        );
    }

    /**
     * Returns the selectors for a scan over the whole index.
     *
     * @param ctx the full scan context
     * @return the begin and end selectors
     */
    private static SelectorPair calculateFullScanSelectors(FullScanContext ctx) {
        return new SelectorPair(
                KeySelector.firstGreaterOrEqual(IndexKeys.entriesPrefix(ctx.indexSubspace())),
                KeySelector.firstGreaterOrEqual(createIndexEntriesBoundary(ctx.indexSubspace()))
        );
    }

    /**
     * Returns the selectors for an index scan with one predicate. NE scans the whole index and
     * filters the results.
     *
     * @param ctx the index scan context with the predicate
     * @return the begin and end selectors
     */
    private static SelectorPair calculateIndexScanSelectors(IndexScanContext ctx) {
        BqlValue resolvedOperand = ctx.predicate().operand().resolve(ctx.getParameters());
        return constructSelectorsForIndexScan(
                ctx.indexSubspace(),
                ctx.predicate().op(),
                resolvedOperand,
                ctx.index(),
                ctx.collation(),
                ctx.collatorCache());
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
        Object indexValue = toIndexValue((BqlValue) operand, definition.bsonType(),
                definition.sortDirection(), definition.nullPosition(), collation, collatorCache);
        byte[] indexKey = SingleFieldIndexKeys.entryPrefix(indexSubspace, indexValue);
        Object nullValue = IndexValueCodec.encode(null, definition.sortDirection(), definition.nullPosition(), null, null);
        byte[] nullKey = SingleFieldIndexKeys.entryPrefix(indexSubspace, nullValue);
        byte[] openBeginKey = openBegin(IndexKeys.entriesPrefix(indexSubspace), nullKey, definition.nullPosition());
        byte[] openEndKey = openEnd(createIndexEntriesBoundary(indexSubspace), nullKey, definition.nullPosition());

        return switch (keySpaceOperator(operator, definition.sortDirection())) {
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
                KeySelector end = KeySelector.firstGreaterOrEqual(openEndKey);
                yield new SelectorPair(begin, end);
            }
            case GTE -> {
                // GTE: start at the first entry with this value, end after the last non-null entry
                KeySelector begin = KeySelector.firstGreaterOrEqual(indexKey);
                KeySelector end = KeySelector.firstGreaterOrEqual(openEndKey);
                yield new SelectorPair(begin, end);
            }
            case LT -> {
                // LT: start at the first non-null entry, end before the first entry with this value
                KeySelector begin = KeySelector.firstGreaterOrEqual(openBeginKey);
                KeySelector end = KeySelector.firstGreaterOrEqual(indexKey);
                yield new SelectorPair(begin, end);
            }
            case LTE -> {
                // LTE: start at the first non-null entry, end after the last entry with this value
                KeySelector begin = KeySelector.firstGreaterOrEqual(openBeginKey);
                byte[] endKey = ByteArrayUtil.strinc(indexKey);
                KeySelector end = KeySelector.firstGreaterOrEqual(endKey);
                yield new SelectorPair(begin, end);
            }
            case NE -> {
                // NE needs two ranges, so scan the whole index and filter
                KeySelector begin = KeySelector.firstGreaterOrEqual(IndexKeys.entriesPrefix(indexSubspace));
                KeySelector end = KeySelector.firstGreaterOrEqual(createIndexEntriesBoundary(indexSubspace));
                yield new SelectorPair(begin, end);
            }
            default -> throw new UnsupportedOperationException("Index scan not supported for operator: " + operator);
        };
    }

    /**
     * Returns the operator to apply to index keys for an operator on field values. A greater value
     * has a smaller key in a DESC field, so GT and LT change places, and so do GTE and LTE.
     *
     * @param operator  the operator on field values
     * @param direction the sort direction of the index field
     * @return the operator on index keys
     */
    static Operator keySpaceOperator(Operator operator, SortDirection direction) {
        if (direction != SortDirection.DESC) {
            return operator;
        }
        return switch (operator) {
            case GT -> Operator.LT;
            case GTE -> Operator.LTE;
            case LT -> Operator.GT;
            case LTE -> Operator.GTE;
            default -> operator;
        };
    }

    /**
     * Returns the first key after all index entries.
     */
    private static byte[] createIndexEntriesBoundary(DirectorySubspace indexSubspace) {
        byte[] prefix = IndexKeys.entriesPrefix(indexSubspace);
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
        boolean includeLower = predicate.includeLower();
        boolean includeUpper = predicate.includeUpper();
        if (index.sortDirection() == SortDirection.DESC) {
            // A greater value has a smaller key in a DESC index, so the bounds change places
            BqlValue bound = lowerBound;
            lowerBound = upperBound;
            upperBound = bound;
            boolean include = includeLower;
            includeLower = includeUpper;
            includeUpper = include;
        }

        // Lower bound
        if (lowerBound != null) {
            Object lowerIndexValue = toIndexValue(lowerBound, index.bsonType(),
                    index.sortDirection(), index.nullPosition(), collation, collatorCache);
            byte[] lowerKey = SingleFieldIndexKeys.entryPrefix(indexSubspace, lowerIndexValue);

            if (includeLower) {
                beginSelector = KeySelector.firstGreaterOrEqual(lowerKey);
            } else {
                byte[] endKey = ByteArrayUtil.strinc(lowerKey);
                beginSelector = KeySelector.firstGreaterThan(endKey);
            }
        } else {
            beginSelector = KeySelector.firstGreaterOrEqual(IndexKeys.entriesPrefix(indexSubspace));
        }

        // Upper bound
        if (upperBound != null) {
            Object upperIndexValue = toIndexValue(upperBound, index.bsonType(),
                    index.sortDirection(), index.nullPosition(), collation, collatorCache);
            byte[] upperKey = SingleFieldIndexKeys.entryPrefix(indexSubspace, upperIndexValue);

            if (includeUpper) {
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

    /**
     * Returns the selectors for a compound index scan. The values of the EQ filters form the key
     * prefix, and the scan covers every key with that prefix. A range filter on the field after
     * the prefix moves the begin selector, the end selector, or both.
     *
     * @param ctx the compound scan context with the filters
     * @return the begin and end selectors
     */
    private static SelectorPair calculateCompoundScanSelectors(CompoundScanContext ctx) {
        List<Object> eqValues = new ArrayList<>();
        List<CompoundIndexScanFilter> rangeFilters = new ArrayList<>();
        for (CompoundIndexScanFilter filter : ctx.filters()) {
            if (filter.op() == Operator.EQ) {
                eqValues.add(compoundIndexValue(ctx, filter));
            } else {
                rangeFilters.add(filter);
            }
        }

        byte[] eqPrefix = CompoundIndexKeys.entryPrefix(ctx.indexSubspace(), eqValues);
        CompoundIndexScanNode.RangeBounds bounds = CompoundIndexScanNode.findRangeBounds(ctx.index(), rangeFilters);
        CompoundIndexScanFilter lowerFilter = bounds.lower();
        CompoundIndexScanFilter upperFilter = bounds.upper();

        // Without a range filter the scan covers the whole EQ prefix. With a range filter, a
        // missing bound stops at the null entries of the range field.
        byte[] openBeginKey = eqPrefix;
        byte[] openEndKey = ByteArrayUtil.strinc(eqPrefix);
        CompoundIndexScanFilter rangeFilter = lowerFilter != null ? lowerFilter : upperFilter;
        if (rangeFilter != null) {
            CompoundIndexField field = ctx.index().field(rangeFilter.selector());
            Object nullValue = IndexValueCodec.encode(null, field.sortDirection(), field.nullPosition(), null, null);
            byte[] nullKey = compoundKey(ctx, eqValues, nullValue);
            openBeginKey = openBegin(openBeginKey, nullKey, field.nullPosition());
            openEndKey = openEnd(openEndKey, nullKey, field.nullPosition());
        }

        KeySelector begin;
        if (lowerFilter != null) {
            byte[] fullKey = compoundKey(ctx, eqValues, compoundIndexValue(ctx, lowerFilter));
            begin = (lowerFilter.op() == Operator.GT)
                    ? KeySelector.firstGreaterOrEqual(ByteArrayUtil.strinc(fullKey))
                    : KeySelector.firstGreaterOrEqual(fullKey);
        } else {
            begin = KeySelector.firstGreaterOrEqual(openBeginKey);
        }

        KeySelector end;
        if (upperFilter != null) {
            byte[] fullKey = compoundKey(ctx, eqValues, compoundIndexValue(ctx, upperFilter));
            end = (upperFilter.op() == Operator.LT)
                    ? KeySelector.firstGreaterOrEqual(fullKey)
                    : KeySelector.firstGreaterOrEqual(ByteArrayUtil.strinc(fullKey));
        } else {
            end = KeySelector.firstGreaterOrEqual(openEndKey);
        }

        return new SelectorPair(begin, end);
    }

    private static Object compoundIndexValue(CompoundScanContext ctx, CompoundIndexScanFilter filter) {
        BqlValue resolved = filter.operand().resolve(ctx.getParameters());
        CompoundIndexField field = ctx.index().field(filter.selector());
        return toIndexValue(resolved, filter.bsonType(),
                field.sortDirection(), field.nullPosition(), ctx.collation(), ctx.collatorCache());
    }

    private static byte[] compoundKey(CompoundScanContext ctx, List<Object> eqValues, Object value) {
        List<Object> values = new ArrayList<>(eqValues.size() + 1);
        values.addAll(eqValues);
        values.add(value);
        return CompoundIndexKeys.entryPrefix(ctx.indexSubspace(), values);
    }

    /**
     * Returns the first key of a range that has no lower bound. Comparison operators never match
     * null, so the range starts after the null entries when they are at the start of the key order.
     *
     * @param rangeBegin   the first key of the range when null entries are included
     * @param nullKey      the key prefix of the null entries
     * @param nullPosition the null position of the index field
     * @return the first key of the range
     */
    private static byte[] openBegin(byte[] rangeBegin, byte[] nullKey, NullPosition nullPosition) {
        return nullPosition == NullPosition.LAST ? rangeBegin : ByteArrayUtil.strinc(nullKey);
    }

    /**
     * Returns the key that ends a range that has no upper bound. Comparison operators never match
     * null, so the range ends before the null entries when they are at the end of the key order.
     *
     * @param rangeEnd     the key that ends the range when null entries are included
     * @param nullKey      the key prefix of the null entries
     * @param nullPosition the null position of the index field
     * @return the key that ends the range
     */
    private static byte[] openEnd(byte[] rangeEnd, byte[] nullKey, NullPosition nullPosition) {
        return nullPosition == NullPosition.LAST ? nullKey : rangeEnd;
    }

    private static Object toIndexValue(BqlValue value, BsonType targetType, SortDirection direction, NullPosition nullPosition,
                                       Collation collation, CollatorCache collatorCache) {
        Object indexValue = extractIndexValueFromBqlValue(value, targetType);
        return IndexValueCodec.encode(indexValue, direction, nullPosition, collation, collatorCache);
    }
}
