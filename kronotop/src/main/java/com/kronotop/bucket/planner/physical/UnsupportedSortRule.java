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
        List<PhysicalFilter> filters = new ArrayList<>();
        collectFilters(plan, filters);
        Set<String> eqFields = eqFieldsOutsideSortBy(context, filters);
        if (context.getSortBy().size() > 1) {
            return describeCompoundIndexNeeded(context, eqFields);
        }

        String sortByField = context.getSortByField();
        String rangePrefixField = findCompoundRangePrefixConflict(context, filters, sortByField);
        if (rangePrefixField != null) {
            return new Violation(
                    "SORTBY '" + sortByField + "' cannot be executed because a range filter on '"
                            + rangePrefixField + "' breaks compound index ordering",
                    "use an equality filter on '" + rangePrefixField + "'");
        }

        SingleFieldIndex index = context.getMetadata().singleFieldIndexes().getIndex(sortByField, IndexSelectionPolicy.READ);
        if (index != null && !index.definition().supportsCollation(context.getCollation())) {
            return new Violation(
                    "SORTBY '" + sortByField + "' cannot use the existing index because its collation does not match the query collation",
                    "use a collation that matches the index on '" + sortByField + "'");
        }

        if (!eqFields.isEmpty()) {
            return describeCompoundIndexNeeded(context, eqFields);
        }

        // An index on the sort field is enough only when no filter is on another field.
        if (index == null && filtersOnly(plan, sortByField)) {
            return new Violation(
                    "SORTBY '" + sortByField + "' requires an index that provides natural ordering",
                    "create an index on '" + sortByField + "'");
        }

        return new Violation(
                "SORTBY '" + sortByField + "' cannot be used because the query's execution plan does not provide natural ordering on this field",
                "use a filter that scans the index on '" + sortByField
                        + "', or equality filters on the other fields with a compound index that ends with '" + sortByField + "'");
    }

    // Describes the violation of a SORTBY that needs a compound index. The hint names the fields
    // of that index: the fields with an EQ filter first, then the SORTBY fields.
    private static Violation describeCompoundIndexNeeded(PlannerContext context, Set<String> eqFields) {
        List<String> sortFields = new ArrayList<>();
        for (SortField sortField : context.getSortBy()) {
            sortFields.add(sortField.field() + " " + sortField.direction());
        }
        String ordering = String.join(", ", sortFields);
        List<String> hintFields = new ArrayList<>(eqFields);
        hintFields.add(ordering);
        return new Violation(
                "SORTBY '" + ordering + "' requires a compound index that provides this ordering",
                "create a compound index on (" + String.join(", ", hintFields) + ")");
    }

    // Returns the fields that have an EQ filter and are not SORTBY fields, in the order of the
    // filters.
    private static Set<String> eqFieldsOutsideSortBy(PlannerContext context, List<PhysicalFilter> filters) {
        Set<String> eqFields = new LinkedHashSet<>();
        for (PhysicalFilter filter : filters) {
            if (filter.op() == Operator.EQ) {
                eqFields.add(filter.selector());
            }
        }
        for (SortField sortField : context.getSortBy()) {
            eqFields.remove(sortField.field());
        }
        return eqFields;
    }

    // Returns true if every filter of the plan is on the given field. A plan with no filter also
    // returns true.
    //   Field age:
    //   - {} and {age: {$gt: 5}}: true.
    //   - {status: 'a'} and {age: 1, status: 'a'}: false.
    //   - $not, $nor and $elemMatch: false.
    private static boolean filtersOnly(PhysicalNode node, String field) {
        return switch (node) {
            case PhysicalTrue ignored -> true;
            case PhysicalFilter filter -> filter.selector().equals(field);
            case PhysicalFullScan scan -> filtersOnly(scan.node(), field);
            case PhysicalIndexScan scan -> filtersOnly(scan.node(), field);
            case PhysicalRangeScan scan -> scan.selector().equals(field);
            case PhysicalAnd and -> allFilterOnly(and.children(), field);
            case PhysicalOr or -> allFilterOnly(or.children(), field);
            case PhysicalCompoundIndexScan scan -> allFilterOnly(scan.filters(), field);
            default -> false;
        };
    }

    private static boolean allFilterOnly(List<? extends PhysicalNode> nodes, String field) {
        for (PhysicalNode node : nodes) {
            if (!filtersOnly(node, field)) {
                return false;
            }
        }
        return true;
    }

    /**
     * Checks available compound indexes for the case where a compound index contains the
     * sortByField but a range filter on a prefix field breaks the ordering guarantee.
     * Returns the conflicting prefix field name, or null if no such conflict exists.
     */
    private static String findCompoundRangePrefixConflict(PlannerContext context, List<PhysicalFilter> filters, String sortByField) {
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
            case PhysicalIndexScan scan -> collectFilters(scan.node(), filters);
            case PhysicalIndexIntersection intersection -> filters.addAll(intersection.filters());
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
