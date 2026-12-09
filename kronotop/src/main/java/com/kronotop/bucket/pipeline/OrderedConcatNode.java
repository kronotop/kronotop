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

import com.apple.foundationdb.tuple.ByteArrayUtil;
import com.kronotop.bucket.BSONUtil;
import com.kronotop.bucket.Collation;
import com.kronotop.bucket.CollatorCache;
import com.kronotop.bucket.SortField;
import com.kronotop.bucket.TypeBracketComparator;
import com.kronotop.bucket.bql.ast.BqlValue;
import com.kronotop.bucket.bql.ast.StringVal;
import com.kronotop.bucket.index.IndexDefinition;
import com.kronotop.bucket.index.IndexMaintainer;
import com.kronotop.bucket.index.SortDirection;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Runs its child scans one after the other. A child finishes before the next one starts.
 * <p>
 * A query with an $in filter and SORTBY uses this node. Each child scans the same index for one
 * value of the $in list. The index is a single-field index or a compound index. The children run
 * from the smallest value to the largest, so the documents come out in the SORTBY order and the
 * engine does not scan the whole index. If SORTBY names the $in field with DESC, the children run
 * from the largest value to the smallest.
 * <pre>
 * Index on age, age $in [30, 10], SORTBY age ASC:
 * scan age = 10, then scan age = 30
 * </pre>
 */
public class OrderedConcatNode extends AbstractLogicalNode implements LogicalNode {
    private final String valueField;

    /**
     * Creates a node that runs the given scans one after the other.
     *
     * @param id         the node ID
     * @param children   the scans to run, one for each value of the $in list
     * @param valueField the field that has the $in filter
     */
    public OrderedConcatNode(int id, List<PipelineNode> children, String valueField) {
        super(id, children);
        this.valueField = valueField;
    }

    /**
     * Returns the children in the order they run for this query. The order comes from the
     * parameters of the query, so a cached plan sorts again for each new set of values. It is
     * computed once and kept in the execution state of this node.
     */
    List<PipelineNode> getOrderedChildren(QueryContext ctx) {
        ExecutionState state = ctx.getOrCreateExecutionState(id());
        List<PipelineNode> orderedChildren = state.getOrderedChildren();
        if (orderedChildren == null) {
            orderedChildren = sortByScanValue(ctx);
            state.setOrderedChildren(orderedChildren);
        }
        return orderedChildren;
    }

    // Sorts the children by the value each one scans, descending if SORTBY reads the value field
    // in DESC order.
    // A child that scans the same value as the child before it is left out, so a repeated value
    // such as $in: [5, 5] does not return its documents twice.
    private List<PipelineNode> sortByScanValue(QueryContext ctx) {
        Comparator<PipelineNode> byScanValue = scanValueComparator(ctx);
        List<PipelineNode> sorted = new ArrayList<>(children());
        sorted.sort(byScanValue);

        List<PipelineNode> distinct = new ArrayList<>(sorted.size());
        for (PipelineNode child : sorted) {
            if (distinct.isEmpty() || byScanValue.compare(distinct.getLast(), child) != 0) {
                distinct.add(child);
            }
        }
        return isValueFieldDescending(ctx) ? distinct.reversed() : distinct;
    }

    // Returns true if SORTBY names the value field with the DESC direction.
    private boolean isValueFieldDescending(QueryContext ctx) {
        for (SortField sortField : ctx.options().getSortBy()) {
            if (sortField.field().equals(valueField)) {
                return sortField.direction() == SortDirection.DESC;
            }
        }
        return false;
    }

    // Returns a comparator that orders the children as the index orders the values they scan.
    // Every child scans the same index, so the collation of the first child applies to all.
    private Comparator<PipelineNode> scanValueComparator(QueryContext ctx) {
        List<BqlValue> parameters = ctx.getParameters();
        IndexDefinition index = ((ScanNode) children().getFirst()).getIndexDefinition();
        Collation collation = IndexMaintainer.resolveCollation(index, ctx.metadata());
        return (a, b) -> compareScanValues(ctx, collation, scanValue(a, parameters), scanValue(b, parameters));
    }

    // Returns the value of the value field that the child scans.
    private BqlValue scanValue(PipelineNode child, List<BqlValue> parameters) {
        Operand operand = switch (child) {
            case IndexScanNode scan -> scan.predicate().operand();
            case CompoundIndexScanNode scan -> scan.eqFilter(valueField).operand();
            default -> throw new IllegalStateException(
                    "Unexpected child of OrderedConcatNode: " + child.getClass().getSimpleName());
        };
        return operand.resolve(parameters);
    }

    // Compares two values as the index does. An index with a collation stores the collation key
    // of a string, so two strings are compared by their keys.
    //   'a' and 'B' with a case-insensitive collation:
    //   - by collation key: 'a' comes before 'B'. Works, this is the order of the index.
    //   - as plain strings: 'B' (0x42) comes before 'a' (0x61). Fails.
    private static int compareScanValues(QueryContext ctx, Collation collation, BqlValue a, BqlValue b) {
        if (collation != null && a instanceof StringVal(String strA) && b instanceof StringVal(String strB)) {
            CollatorCache collatorCache = ctx.env().collatorCache();
            return ByteArrayUtil.compareUnsigned(
                    (byte[]) IndexMaintainer.applyCollation(strA, collation, collatorCache),
                    (byte[]) IndexMaintainer.applyCollation(strB, collation, collatorCache));
        }
        return TypeBracketComparator.INSTANCE.compare(
                BSONUtil.bqlValueToBsonValue(a),
                BSONUtil.bqlValueToBsonValue(b));
    }

    @Override
    public void execute(QueryContext ctx) {
        PipelineNode activeChild = findActiveChild(ctx);

        if (activeChild == null) {
            ctx.getOrCreateExecutionState(id()).setExhausted(true);
            return;
        }

        DocumentLocationSink childSink = ctx.sinks().loadDocumentLocationSink(activeChild.id());
        if (childSink != null && childSink.size() > 0) {
            DocumentLocationSink ourSink = ctx.sinks().loadOrCreateDocumentLocationSink(id());
            for (DocumentLocation loc : childSink.entries()) {
                ourSink.append(loc);
            }
            childSink.clear();
        }

        ExecutionState activeState = ctx.getOrCreateExecutionState(activeChild.id());
        if (activeState.isExhausted()) {
            boolean allDone = true;
            for (PipelineNode child : getOrderedChildren(ctx)) {
                if (!ctx.getOrCreateExecutionState(child.id()).isExhausted()) {
                    allDone = false;
                    break;
                }
            }
            if (allDone) {
                ctx.getOrCreateExecutionState(id()).setExhausted(true);
            }
        }
    }

    private PipelineNode findActiveChild(QueryContext ctx) {
        for (PipelineNode child : getOrderedChildren(ctx)) {
            if (!ctx.getOrCreateExecutionState(child.id()).isExhausted()) {
                return child;
            }
        }
        return null;
    }
}
