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

package com.kronotop.bucket.planner.physical;

import com.kronotop.bucket.SortField;
import com.kronotop.bucket.index.CompoundIndex;
import com.kronotop.bucket.index.CompoundIndexField;
import com.kronotop.bucket.index.IndexSelectionPolicy;
import com.kronotop.bucket.index.SingleFieldIndex;
import com.kronotop.bucket.planner.Operator;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Describes why a plan cannot return its results in the SORTBY order, and guides the user toward
 * an index or an option that fixes it. It does not decide whether the plan provides the order.
 */
public final class UnsupportedSortRule {

    private UnsupportedSortRule() {
    }

    /**
     * Describes the SORTBY violation of a plan that does not provide the SORTBY order.
     *
     * @param context the planner context with the metadata and the SORTBY fields
     * @param plan    the optimized physical plan
     * @return the violation with a message and a hint
     */
    public static Violation describe(PlannerContext context, PhysicalNode plan) {
        if (context.getSortBy().size() > 1) {
            return describeSortFields(context, plan);
        }

        String sortByField = context.getSortByField();
        String rangePrefixField = findCompoundRangePrefixConflict(context, plan, sortByField);
        if (rangePrefixField != null) {
            return new Violation(
                    "SORTBY '" + sortByField + "' cannot be executed because a range filter on '"
                            + rangePrefixField + "' breaks compound index ordering",
                    "use an equality filter on '" + rangePrefixField
                            + "' or create an index on '" + sortByField + "'");
        }

        SingleFieldIndex index = context.getMetadata().singleFieldIndexes().getIndex(sortByField, IndexSelectionPolicy.READ);
        if (index != null) {
            if (!index.definition().supportsCollation(context.getCollation())) {
                return new Violation(
                        "SORTBY '" + sortByField + "' cannot use the existing index because its collation does not match the query collation",
                        "use a collation that matches the index on '" + sortByField + "'");
            }
            return new Violation(
                    "SORTBY '" + sortByField + "' cannot be used because the query's execution plan does not provide natural ordering on this field",
                    "create a compound index with equality-filtered fields followed by '" + sortByField + "'");
        }

        return new Violation(
                "SORTBY '" + sortByField + "' requires an index that provides natural ordering",
                "create an index on '" + sortByField + "'");
    }

    // Describes the violation of a SORTBY with two or more fields. Only a compound index can
    // provide this order, so the hint names the fields of that index.
    private static Violation describeSortFields(PlannerContext context, PhysicalNode plan) {
        List<PhysicalFilter> filters = new ArrayList<>();
        collectFilters(plan, filters);
        Set<String> indexFields = new LinkedHashSet<>();
        for (PhysicalFilter filter : filters) {
            if (filter.op() == Operator.EQ) {
                indexFields.add(filter.selector());
            }
        }
        List<String> sortFields = new ArrayList<>();
        for (SortField sortField : context.getSortBy()) {
            indexFields.remove(sortField.field());
            sortFields.add(sortField.field() + " " + sortField.direction());
        }
        String ordering = String.join(", ", sortFields);
        List<String> hintFields = new ArrayList<>(indexFields);
        hintFields.add(ordering);
        return new Violation(
                "SORTBY '" + ordering + "' requires a compound index that provides this ordering",
                "create a compound index on (" + String.join(", ", hintFields) + ")");
    }

    /**
     * Checks available compound indexes for the case where a compound index contains the
     * sortByField but a range filter on a prefix field breaks the ordering guarantee.
     * Returns the conflicting prefix field name, or null if no such conflict exists.
     */
    private static String findCompoundRangePrefixConflict(PlannerContext context, PhysicalNode plan, String sortByField) {
        List<PhysicalFilter> filters = new ArrayList<>();
        collectFilters(plan, filters);

        for (CompoundIndex compoundIndex : context.getMetadata().compoundIndexes().getIndexes(IndexSelectionPolicy.READ)) {
            List<CompoundIndexField> fields = compoundIndex.definition().fields();

            int sortFieldPos = -1;
            for (int i = 0; i < fields.size(); i++) {
                if (fields.get(i).selector().equals(sortByField)) {
                    sortFieldPos = i;
                    break;
                }
            }

            if (sortFieldPos == -1) {
                continue;
            }

            for (int i = 0; i < sortFieldPos; i++) {
                String prefixSelector = fields.get(i).selector();
                for (PhysicalFilter filter : filters) {
                    if (filter.selector().equals(prefixSelector) && isRangeOperator(filter.op())) {
                        return prefixSelector;
                    }
                }
            }
        }

        return null;
    }

    private static void collectFilters(PhysicalNode node, List<PhysicalFilter> filters) {
        switch (node) {
            case PhysicalFilter filter -> filters.add(filter);
            case PhysicalFullScan scan -> collectFilters(scan.node(), filters);
            case PhysicalAnd and -> {
                for (PhysicalNode child : and.children()) {
                    collectFilters(child, filters);
                }
            }
            case PhysicalCompoundIndexScan scan -> filters.addAll(scan.filters());
            default -> {
            }
        }
    }

    private static boolean isRangeOperator(Operator op) {
        return op == Operator.GT || op == Operator.GTE || op == Operator.LT || op == Operator.LTE;
    }
}
