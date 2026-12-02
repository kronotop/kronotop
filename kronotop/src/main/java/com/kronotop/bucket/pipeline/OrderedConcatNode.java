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
import com.kronotop.bucket.TypeBracketComparator;
import com.kronotop.bucket.bql.ast.BqlValue;
import com.kronotop.bucket.bql.ast.StringVal;
import com.kronotop.bucket.index.IndexDefinition;
import com.kronotop.bucket.index.IndexMaintainer;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Executes child scan nodes sequentially, exhausting one child before moving to the next. Used
 * by {@code $in + SORTBY} on the same indexed field: children are EQ scans on that field. They
 * run in the order of the values of the running query, producing globally sorted results
 * without scanning the entire index.
 */
public class OrderedConcatNode extends AbstractLogicalNode implements LogicalNode {

    public OrderedConcatNode(int id, List<PipelineNode> children) {
        super(id, children);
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

    // Sorts the children by the value each one scans, descending if the query reads in reverse.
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
        return ctx.options().isReverse() ? distinct.reversed() : distinct;
    }

    // Returns a comparator that orders the children as the index orders the values they scan.
    // Every child scans the same index, so the collation of the first child applies to all.
    private Comparator<PipelineNode> scanValueComparator(QueryContext ctx) {
        List<BqlValue> parameters = ctx.getParameters();
        IndexDefinition index = ((IndexScanNode) children().getFirst()).getIndexDefinition();
        Collation collation = IndexMaintainer.resolveCollation(index, ctx.metadata());
        return (a, b) -> compareScanValues(ctx, collation, scanValue(a, parameters), scanValue(b, parameters));
    }

    private static BqlValue scanValue(PipelineNode child, List<BqlValue> parameters) {
        return ((IndexScanNode) child).predicate().operand().resolve(parameters);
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
