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

import com.apple.foundationdb.KeyValue;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.async.AsyncIterable;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.Tuple;
import com.kronotop.bucket.Collation;
import com.kronotop.bucket.CollatorCache;
import com.kronotop.bucket.bql.ast.BqlValue;
import com.kronotop.bucket.index.*;
import com.kronotop.bucket.planner.Operator;
import com.kronotop.volume.EntryMetadata;
import org.bson.BsonType;
import org.bson.types.ObjectId;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Pipeline scan node that runs a single FoundationDB range scan on a compound index subspace.
 *
 * <p>The filters form an equality prefix and an optional range on the field after that prefix.
 * {@link SelectorCalculator} builds the begin and end KeySelectors from them, and the node reads
 * the range with a single {@code getRange} call.</p>
 */
public class CompoundIndexScanNode extends AbstractScanNode implements ScanNode {
    private final CompoundIndexDefinition index;
    private final List<CompoundIndexScanFilter> filters;

    public CompoundIndexScanNode(int id, CompoundIndexDefinition index, List<CompoundIndexScanFilter> filters) {
        super(id);
        this.index = index;
        this.filters = filters;
    }

    public CompoundIndexDefinition indexDefinition() {
        return index;
    }

    public List<CompoundIndexScanFilter> filters() {
        return filters;
    }

    @Override
    public CompoundIndexDefinition getIndexDefinition() {
        return index;
    }

    @Override
    public void execute(QueryContext ctx, Transaction tr) {
        CompoundIndex compoundIndex = ctx.metadata().compoundIndexes().getIndexByName(index.name(), IndexSelectionPolicy.READ);
        if (compoundIndex == null) {
            throw new IllegalStateException("Compound index not found: " + index.name());
        }
        DirectorySubspace indexSubspace = compoundIndex.subspace();
        ExecutionState state = ctx.getOrCreateExecutionState(id());
        List<BqlValue> parameters = ctx.getParameters();

        Collation collation = IndexMaintainer.resolveCollation(index, ctx.metadata());
        CollatorCache collatorCache = ctx.env().collatorCache();

        boolean shouldReverse = getShouldReverseForCompoundIndex(ctx);
        state.setScanReversed(shouldReverse);
        SelectorPair selectors = resolveSelectors(ctx, state,
                () -> SelectorCalculator.calculate(
                        new CompoundScanContext(indexSubspace, index, filters, parameters, collation, collatorCache)));
        AsyncIterable<KeyValue> indexEntries = getRange(tr, ctx, selectors.begin(), selectors.end(), state.getLimit(), shouldReverse);

        DocumentLocationSink sink = ctx.sinks().loadOrCreateDocumentLocationSink(id());
        byte[] lastKey = null;
        int counter = 0;
        int fieldCount = index.fields().size();

        for (KeyValue kv : indexEntries) {
            Tuple keyTuple = indexSubspace.unpack(kv.getKey());
            // Key layout: (ENTRIES, val1, ..., valN, ObjectId)
            byte[] objectIdBytes = keyTuple.getBytes(fieldCount + 1);
            ObjectId objectId = new ObjectId(objectIdBytes);

            IndexEntry indexEntryData = IndexEntry.decode(kv.getValue());
            int shardId = indexEntryData.shardId();
            EntryMetadata entryMetadata = EntryMetadata.decode(indexEntryData.entryMetadata());

            DocumentLocation location = new DocumentLocation(objectId, shardId, entryMetadata);
            lastKey = kv.getKey();
            location.setIndexKey(lastKey);
            sink.append(location);
            counter++;
        }

        if (lastKey != null) {
            ctx.env().cursorManager().savePosition(state, lastKey);
        }
        state.setExhausted(counter <= 0);
    }

    private boolean getShouldReverseForCompoundIndex(QueryContext ctx) {
        String sortByField = ctx.options().getSortByField();
        if (sortByField == null) {
            return ctx.options().isReverse();
        }

        // If sortByField is an EQ filter field, all values are identical, so reversing is pointless
        if (isEqFilterField(sortByField)) {
            return false;
        }

        // If sortByField is the natural sort field (first non-EQ field), reverse when the query
        // asks for the opposite of the field's own direction
        if (isFirstNonEqField(sortByField)) {
            return ctx.options().isReverse() != (index.field(sortByField).sortDirection() == SortDirection.DESC);
        }
        return false;
    }

    /**
     * Returns whether the given field is the first index field without an EQ filter.
     *
     * <p>The index fields are checked in order. Fields with an EQ filter form an equality prefix:
     * their values are constant, so they are trivially sorted. The first non-EQ field is sorted
     * naturally by tuple ordering. The fields after it are not naturally sorted.</p>
     */
    private boolean isFirstNonEqField(String sortByField) {
        Map<String, Operator> filterOps = new HashMap<>();
        for (CompoundIndexScanFilter filter : filters) {
            filterOps.put(filter.selector(), filter.op());
        }

        for (CompoundIndexField field : index.fields()) {
            if (filterOps.get(field.selector()) != Operator.EQ) {
                // First non-EQ field: the only field after the EQ prefix that is naturally sorted
                return field.selector().equals(sortByField);
            }
        }
        return false;
    }

    private boolean isEqFilterField(String field) {
        for (CompoundIndexScanFilter filter : filters) {
            if (filter.selector().equals(field) && filter.op() == Operator.EQ) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns the lower (GT/GTE) and upper (LT/LTE) bound filters of the given range filters, in
     * the key order of the index. The filter of a DESC field comes back with its operator flipped,
     * because a greater value has a smaller key in that field.
     *
     * @param index        the compound index definition
     * @param rangeFilters the non-EQ filters of a compound index scan
     * @return the bounds; a missing bound is {@code null}
     */
    static RangeBounds findRangeBounds(CompoundIndexDefinition index, List<CompoundIndexScanFilter> rangeFilters) {
        CompoundIndexScanFilter lower = null;
        CompoundIndexScanFilter upper = null;
        for (CompoundIndexScanFilter rf : rangeFilters) {
            Operator op = SelectorCalculator.keySpaceOperator(rf.op(), index.field(rf.selector()).sortDirection());
            CompoundIndexScanFilter keyFilter = op == rf.op()
                    ? rf
                    : new CompoundIndexScanFilter(rf.selector(), op, rf.operand(), rf.bsonType());
            if (op == Operator.GT || op == Operator.GTE) {
                lower = keyFilter;
            } else if (op == Operator.LT || op == Operator.LTE) {
                upper = keyFilter;
            }
        }
        return new RangeBounds(lower, upper);
    }

    /**
     * A single filter within a compound index scan.
     */
    public record CompoundIndexScanFilter(String selector, Operator op, Operand operand, BsonType bsonType) {
    }

    /**
     * Holds the lower and upper bound filters of a compound index range scan, in key order.
     */
    record RangeBounds(CompoundIndexScanFilter lower, CompoundIndexScanFilter upper) {
    }
}
