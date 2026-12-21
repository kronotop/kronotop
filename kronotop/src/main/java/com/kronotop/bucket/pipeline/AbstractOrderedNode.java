/*
 * Copyright (c) 2023-2026 Burak Sezer
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package com.kronotop.bucket.pipeline;

import com.apple.foundationdb.tuple.ByteArrayUtil;
import com.kronotop.bucket.*;
import com.kronotop.bucket.bql.ast.BqlValue;
import com.kronotop.bucket.bql.ast.StringVal;
import com.kronotop.bucket.index.IndexDefinition;
import com.kronotop.bucket.index.IndexMaintainer;
import com.kronotop.bucket.index.SortDirection;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

public abstract class AbstractOrderedNode extends AbstractLogicalNode implements LogicalNode {
    final String valueField;

    public AbstractOrderedNode(int id, List<PipelineNode> children, String valueField) {
        super(id, children);
        this.valueField = valueField;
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

    // Returns the value of the value field that the child scans.
    private BqlValue scanValue(PipelineNode child, List<BqlValue> parameters) {
        Operand operand = switch (child) {
            case IndexScanNode scan -> scan.predicate().operand();
            case CompoundIndexScanNode scan -> scan.eqFilter(valueField).operand();
            default -> throw new IllegalStateException(
                    "Unexpected child of " + getClass().getSimpleName() + ": " + child.getClass().getSimpleName());
        };
        return operand.resolve(parameters);
    }

    // Returns a comparator that orders the children as the index orders the values they scan.
    // Every child scans the same index, so the collation of the first child applies to all.
    private Comparator<PipelineNode> scanValueComparator(QueryContext ctx) {
        List<BqlValue> parameters = ctx.getParameters();
        IndexDefinition index = ((ScanNode) children().getFirst()).getIndexDefinition();
        Collation collation = IndexMaintainer.resolveCollation(index, ctx.metadata());
        return (a, b) -> compareScanValues(ctx, collation, scanValue(a, parameters), scanValue(b, parameters));
    }

    // Returns the children in the order they run for this query, without the ones that repeat a
    // value. The order comes from the parameters of the query, so a cached plan sorts again for
    // each new set of values. It is computed once and kept in the execution state of this node.
    @Override
    public List<PipelineNode> children(QueryContext ctx) {
        ExecutionState state = ctx.getOrCreateExecutionState(id());
        List<PipelineNode> orderedChildren = state.getOrderedChildren();
        if (orderedChildren == null) {
            orderedChildren = sortByScanValue(ctx);
            state.setOrderedChildren(orderedChildren);
        }
        return orderedChildren;
    }
}
