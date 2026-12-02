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

import com.kronotop.bucket.Collation;
import com.kronotop.bucket.NumericWidening;
import com.kronotop.bucket.bql.ast.*;
import com.kronotop.bucket.index.*;
import com.kronotop.bucket.planner.Operator;
import com.kronotop.bucket.planner.logical.*;
import org.bson.BsonType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Turns a logical plan into a physical plan.
 * <p>
 * Each logical node becomes a physical node that says how it will run: an index scan,
 * a compound index scan, or a full scan with a filter. The choice depends on which
 * indexes exist for the queried fields and whether the operator and value type fit the
 * index. When no index applies, the planner falls back to a full scan, so an index only
 * changes speed, never the result.
 */
public class PhysicalPlanner {

    public PhysicalPlanner() {
    }

    private static BsonType bqlValueToBsonType(BqlValue bqlValue) {
        return switch (bqlValue) {
            case Int32Val ignored -> BsonType.INT32;
            case Int64Val ignored -> BsonType.INT64;
            case DoubleVal ignored -> BsonType.DOUBLE;
            case Decimal128Val ignored -> BsonType.DECIMAL128;
            case StringVal ignored -> BsonType.STRING;
            case BooleanVal ignored -> BsonType.BOOLEAN;
            case BinaryVal ignored -> BsonType.BINARY;
            case DateTimeVal ignored -> BsonType.DATE_TIME;
            case TimestampVal ignored -> BsonType.TIMESTAMP;
            case ObjectIdVal ignored -> BsonType.OBJECT_ID;
            default -> null;
        };
    }

    /**
     * Transposes a logical plan into a physical plan.
     */
    public PhysicalNode plan(PlannerContext context, LogicalNode logicalPlan) {
        // A query that matches every document can read the index that provides the SORTBY order
        if (logicalPlan instanceof LogicalTrue) {
            return transposeTrue(context);
        }
        return plan(context, logicalPlan, null);
    }

    /**
     * Returns a scan of the compound index that provides the SORTBY order when no single-field
     * index does, or PhysicalTrue otherwise.
     */
    private PhysicalNode transposeTrue(PlannerContext context) {
        if (!context.getSortBy().isEmpty() && !hasSingleFieldIndexForSort(context)) {
            CompoundIndexDefinition index = findCompoundIndexForSort(context);
            if (index != null) {
                return new PhysicalCompoundIndexScan(context.nextId(), index, List.of());
            }
        }
        return new PhysicalTrue(context.nextId());
    }

    /**
     * Returns true if SORTBY has one field and a single-field index on that field can provide the order.
     */
    private boolean hasSingleFieldIndexForSort(PlannerContext context) {
        if (context.getSortBy().size() != 1) {
            return false;
        }
        SingleFieldIndex index = context.getMetadata().singleFieldIndexes().getIndex(context.getSortByField(), IndexSelectionPolicy.READ);
        return index != null && index.definition().supportsCollation(context.getCollation());
    }

    /**
     * Returns a compound index without multi-key fields that returns all of its entries in the
     * SORTBY order, or null.
     */
    private CompoundIndexDefinition findCompoundIndexForSort(PlannerContext context) {
        for (CompoundIndex compoundIndex : context.getMetadata().compoundIndexes().getIndexes(IndexSelectionPolicy.READ)) {
            CompoundIndexDefinition definition = compoundIndex.definition();
            if (definition.fields().stream().noneMatch(CompoundIndexField::multiKey)
                    && isCollationCompatible(context.getCollation(), definition)
                    && providesSortOrder(context, definition, List.of())) {
                return definition;
            }
        }
        return null;
    }

    private boolean providesSortOrder(PlannerContext context, CompoundIndexDefinition definition, List<PhysicalFilter> filters) {
        return PhysicalCompoundIndexScan.sortOrder(definition, filters, context.getSortBy()) != ScanDirection.NONE;
    }

    /**
     * Internal planning method that tracks parent $elemMatch selector for scalar array index lookup.
     *
     * @param elemMatchSelector the selector from parent $elemMatch (null if not inside $elemMatch)
     */
    private PhysicalNode plan(PlannerContext context, LogicalNode logicalPlan, String elemMatchSelector) {
        return switch (logicalPlan) {
            case LogicalFilter filter -> transposeFilter(context, filter, elemMatchSelector);

            case LogicalAnd and -> transposeAnd(context, and, elemMatchSelector);
            case LogicalOr or ->
                    new PhysicalOr(context.nextId(), transposeChildren(context, or.children(), elemMatchSelector));

            case LogicalNot not -> new PhysicalNot(context.nextId(), plan(context, not.child(), elemMatchSelector));
            case LogicalElemMatch elemMatch -> new PhysicalElemMatch(
                    context.nextId(),
                    elemMatch.selector(),
                    // Pass the $elemMatch selector down so a scalar array can look up its index
                    plan(context, elemMatch.subPlan(), elemMatch.selector()),
                    elemMatch.form()
            );

            // TRUE below the root is the sub-plan of an $elemMatch. It matches every array element.
            case LogicalTrue ignored -> new PhysicalTrue(context.nextId());
            case LogicalFalse ignored -> new PhysicalFalse(context.nextId());
        };
    }

    /**
     * Transposes a LogicalAnd node, first attempting compound index matching before
     * falling back to individual child transposition.
     */
    private PhysicalNode transposeAnd(PlannerContext context, LogicalAnd and, String elemMatchSelector) {
        CompoundIndexMatchResult match = tryCompoundIndexMatch(context, and.children(), elemMatchSelector);
        if (match != null) {
            PhysicalCompoundIndexScan compoundScan = new PhysicalCompoundIndexScan(
                    context.nextId(), match.index, match.matchedFilters
            );
            if (match.remainingChildren.isEmpty()) {
                return compoundScan;
            }
            List<PhysicalNode> children = new ArrayList<>();
            children.add(compoundScan);
            for (LogicalNode remaining : match.remainingChildren) {
                children.add(plan(context, remaining, elemMatchSelector));
            }
            return new PhysicalAnd(context.nextId(), children);
        }
        return new PhysicalAnd(context.nextId(), transposeChildren(context, and.children(), elemMatchSelector));
    }

    /**
     * Matches filter children against compound indexes using the prefix rule and returns the
     * match with the most fields, or null. At least 2 matched filters are required, or 1 when
     * the first one is on the leading index field.
     */
    private CompoundIndexMatchResult tryCompoundIndexMatch(PlannerContext context, List<LogicalNode> children, String elemMatchSelector) {
        CompoundIndexMatchResult best = null;

        for (CompoundIndex compoundIndex : context.getMetadata().compoundIndexes().getIndexes(IndexSelectionPolicy.READ)) {
            CompoundIndexDefinition definition = compoundIndex.definition();

            if (!isCollationCompatible(context.getCollation(), definition)) {
                continue;
            }

            List<CompoundIndexField> fields = definition.fields();

            List<PhysicalFilter> matchedFilters = new ArrayList<>();
            // Compared by identity: two filters with equal values are separate conditions
            Set<LogicalNode> matchedChildren = Collections.newSetFromMap(new IdentityHashMap<>());

            for (CompoundIndexField field : fields) {
                List<LogicalFilter> fieldMatches = findMatchingFilters(children, matchedChildren, field, elemMatchSelector);
                if (fieldMatches.isEmpty()) {
                    break;
                }

                boolean hasRange = false;
                for (LogicalFilter filter : selectScanFilters(fieldMatches)) {
                    matchedChildren.add(filter);
                    matchedFilters.add(new PhysicalFilter(
                            context.nextId(), filter.selector(), filter.op(), filter.operand()
                    ));
                    if (filter.op() != Operator.EQ) {
                        hasRange = true;
                    }
                }

                if (hasRange) {
                    break;
                }
            }

            int minRequired = computeMinRequiredFilters(fields, matchedFilters);
            if (matchedFilters.size() >= minRequired && isBetterMatch(context, best, matchedFilters, definition)) {
                List<LogicalNode> remaining = new ArrayList<>();
                for (LogicalNode child : children) {
                    if (!matchedChildren.contains(child)) {
                        remaining.add(child);
                    }
                }
                best = new CompoundIndexMatchResult(definition, matchedFilters, remaining);
            }
        }

        return best;
    }

    /**
     * Determines the minimum number of matched filters required for compound index selection.
     * Allows 1 when matched filters cover the leading prefix field, since a compound index
     * can serve range scans on the leading field via FoundationDB tuple ordering.
     */
    private int computeMinRequiredFilters(List<CompoundIndexField> fields, List<PhysicalFilter> matchedFilters) {
        if (matchedFilters.isEmpty()) {
            return 2;
        }
        // If matched filters cover the first compound index field, the index
        // can serve the query via a prefix range scan. Allow minimum 1.
        if (matchedFilters.getFirst().selector().equals(fields.getFirst().selector())) {
            return 1;
        }
        return 2;
    }

    /**
     * Checks whether the current candidate is a better match than the existing best.
     * More matched fields win. On a tie, the index that provides the SORTBY order wins.
     */
    private boolean isBetterMatch(PlannerContext context, CompoundIndexMatchResult best,
                                  List<PhysicalFilter> matchedFilters, CompoundIndexDefinition definition) {
        if (best == null) {
            return true;
        }
        if (matchedFilters.size() != best.matchedFilters.size()) {
            return matchedFilters.size() > best.matchedFilters.size();
        }
        return !context.getSortBy().isEmpty() && providesSortOrder(context, definition, matchedFilters);
    }

    /**
     * Picks the filters on one compound index field that the index scan takes: one EQ, or one
     * lower bound and one upper bound. The other filters on the field stay as residual filters.
     * <p>
     * Example: {@code a = 5 AND a = 7} with an index on (a, b).
     * <ul>
     *   <li>{@code a = 5} goes to the index and {@code a = 7} stays a filter: works, the scan
     *       reads one key prefix and the filter rejects every entry.</li>
     *   <li>Both go to the index: fails, a key prefix holds one value for each field.</li>
     * </ul>
     */
    private List<LogicalFilter> selectScanFilters(List<LogicalFilter> fieldMatches) {
        List<LogicalFilter> selected = new ArrayList<>(2);
        boolean hasLower = false;
        boolean hasUpper = false;
        for (LogicalFilter filter : fieldMatches) {
            if (filter.op() == Operator.EQ) {
                return List.of(filter);
            }
            boolean isLower = filter.op() == Operator.GT || filter.op() == Operator.GTE;
            if (isLower && !hasLower) {
                selected.add(filter);
                hasLower = true;
            } else if (!isLower && !hasUpper) {
                selected.add(filter);
                hasUpper = true;
            }
        }
        return selected;
    }

    /**
     * Finds LogicalFilter children matching a compound index field by selector, operator, and type.
     */
    private List<LogicalFilter> findMatchingFilters(List<LogicalNode> children, Set<LogicalNode> alreadyMatched,
                                                    CompoundIndexField field, String elemMatchSelector) {
        List<LogicalFilter> result = new ArrayList<>();
        for (LogicalNode child : children) {
            if (alreadyMatched.contains(child)) {
                continue;
            }
            if (!(child instanceof LogicalFilter filter)) {
                continue;
            }
            if (!isCompoundIndexableOperator(filter.op())) {
                continue;
            }

            String filterSelector = resolveSelector(filter.selector(), elemMatchSelector);
            if (!filterSelector.equals(field.selector())) {
                continue;
            }
            if (!isOperandTypeMatch(filter.operand(), field.bsonType())) {
                continue;
            }
            result.add(filter);
        }
        return result;
    }

    /**
     * Resolves the effective selector for index lookup, considering $elemMatch context.
     */
    private String resolveSelector(String filterSelector, String elemMatchSelector) {
        if (elemMatchSelector == null) {
            return filterSelector;
        }
        if (filterSelector.isEmpty()) {
            return elemMatchSelector;
        }
        if (!filterSelector.contains(".")) {
            return elemMatchSelector + "." + filterSelector;
        }
        return filterSelector;
    }

    private boolean isCompoundIndexableOperator(Operator op) {
        return switch (op) {
            case EQ, GT, GTE, LT, LTE -> true;
            default -> false;
        };
    }

    /**
     * Converts a LogicalFilter to a physical node: a single field index scan when an index exists
     * and the operator and type fit, a compound index scan when the field leads a compound index,
     * and a full scan otherwise.
     * <p>
     * With a matching index, $in becomes a union of EQ index scans and $nin an intersection of NE
     * index scans ($nin only on non-multi-key indexes).
     * <p>
     * Inside a scalar array $elemMatch the filter selector is empty, so the $elemMatch selector
     * is used for index lookup.
     *
     * @param elemMatchSelector the selector from parent $elemMatch (null if not inside $elemMatch)
     */
    private PhysicalNode transposeFilter(PlannerContext context, LogicalFilter filter, String elemMatchSelector) {
        // Build the index lookup selector based on $elemMatch context
        String indexLookupSelector = filter.selector();
        if (elemMatchSelector != null) {
            if (indexLookupSelector.isEmpty()) {
                // Scalar array $elemMatch: use the $elemMatch selector directly
                indexLookupSelector = elemMatchSelector;
            } else if (!indexLookupSelector.contains(".")) {
                // Document array $elemMatch with a simple field name: combine with $elemMatch selector
                // e.g., elemMatchSelector="items", filter.selector()="status" -> "items.status"
                indexLookupSelector = elemMatchSelector + "." + indexLookupSelector;
            }
            // If filter.selector() already contains a dot (nested path like "items.price"),
            // it's already fully qualified and shouldn't be combined
        }
        SingleFieldIndex index = context.getMetadata().singleFieldIndexes().getIndex(indexLookupSelector, IndexSelectionPolicy.READ);

        if (index != null && !index.definition().supportsCollation(context.getCollation())) {
            index = null;
        }

        // Handle $in operator with index: transform to OR with multiple EQ index scans
        if (filter.op() == Operator.IN && index != null &&
                isOperandTypeMatch(filter.operand(), index.definition().bsonType())) {
            return transposeInToOr(filter, index, context);
        }

        // Handle $nin operator with index: transform to AND with multiple NE index scans
        // NOTE: Skip optimization for multi-key indexes because NE on multi-key indexes has
        // incorrect semantics for array fields (matches documents where AT LEAST ONE element
        // doesn't match, but $nin requires documents where NO element matches).
        if (filter.op() == Operator.NIN && index != null &&
                !index.definition().multiKey() &&
                isOperandTypeMatch(filter.operand(), index.definition().bsonType())) {
            return transposeNinToAnd(filter, index, context);
        }

        // Skip index scan for $ne on multi-key indexes - would return incorrect results
        // because index scan finds "any element != value" but $ne requires "no element == value"
        if (filter.op() == Operator.NE && index != null && index.definition().multiKey()) {
            PhysicalFilter node = new PhysicalFilter(
                    context.nextId(),
                    filter.selector(),
                    filter.op(),
                    filter.operand()
            );
            return new PhysicalFullScan(context.nextId(), node);
        }

        PhysicalFilter node = new PhysicalFilter(
                context.nextId(),
                filter.selector(),
                filter.op(),
                filter.operand()
        );

        if (index != null && PrimaryIndex.isPrimary(index.definition())) {
            // Index scan on the primary index.
            return new PhysicalIndexScan(context.nextId(), node, index.definition());
        }

        // Compound index for SORTBY: when filter is EQ and sortByField is set,
        // a compound index on (filterField, sortByField) provides both filtering
        // and natural sort order, better than a single-field index plus in-memory sort.
        if (context.getSortByField() != null && filter.op() == Operator.EQ) {
            CompoundIndexMatchResult compoundMatch = tryCompoundIndexMatch(
                    context, List.of(filter), elemMatchSelector);
            if (compoundMatch != null) {
                return new PhysicalCompoundIndexScan(
                        context.nextId(), compoundMatch.index, compoundMatch.matchedFilters);
            }
        }

        // Two or more SORTBY fields need a compound index. A range filter uses it only when it
        // provides the sort order. Otherwise the single-field index below is used.
        if (context.getSortBy().size() > 1 && filter.op() != Operator.EQ && isCompoundIndexableOperator(filter.op())) {
            CompoundIndexMatchResult compoundMatch = tryCompoundIndexMatch(
                    context, List.of(filter), elemMatchSelector);
            if (compoundMatch != null && providesSortOrder(context, compoundMatch.index, compoundMatch.matchedFilters)) {
                return new PhysicalCompoundIndexScan(
                        context.nextId(), compoundMatch.index, compoundMatch.matchedFilters);
            }
        }

        if (index != null &&
                isIndexableOperator(filter.op()) &&
                isOperandTypeMatch(filter.operand(), index.definition().bsonType())) {
            // Index available – use index scan with filter pushdown
            return new PhysicalIndexScan(context.nextId(), node, index.definition());
        }

        // Compound index fallback: when no single-field index exists, try using a compound
        // index whose leading prefix field matches this filter.
        if (isCompoundIndexableOperator(filter.op())) {
            CompoundIndexMatchResult compoundMatch = tryCompoundIndexMatch(
                    context, List.of(filter), elemMatchSelector);
            if (compoundMatch != null) {
                return new PhysicalCompoundIndexScan(
                        context.nextId(), compoundMatch.index, compoundMatch.matchedFilters);
            }
        }

        // Fallback: full scan
        return new PhysicalFullScan(context.nextId(), node);
    }

    /**
     * Rewrites $in on an indexed field as a PhysicalOr of EQ index scans, one per value.
     * A single value becomes one EQ index scan.
     */
    @SuppressWarnings("unchecked")
    private PhysicalNode transposeInToOr(LogicalFilter filter, SingleFieldIndex index, PlannerContext context) {
        List<BqlValue> values = (List<BqlValue>) filter.operand();

        // Single value optimization: just use EQ directly
        if (values.size() == 1) {
            PhysicalFilter eqFilter = new PhysicalFilter(
                    context.nextId(),
                    filter.selector(),
                    Operator.EQ,
                    values.getFirst()
            );
            return new PhysicalIndexScan(context.nextId(), eqFilter, index.definition());
        }

        // Multiple values: create PhysicalOr with EQ index scans for each value
        List<PhysicalNode> indexScans = new ArrayList<>(values.size());
        for (BqlValue value : values) {
            PhysicalFilter eqFilter = new PhysicalFilter(
                    context.nextId(),
                    filter.selector(),
                    Operator.EQ,
                    value
            );
            indexScans.add(new PhysicalIndexScan(context.nextId(), eqFilter, index.definition()));
        }
        return new PhysicalOr(context.nextId(), indexScans);
    }

    /**
     * Rewrites $nin on an indexed field as a PhysicalAnd of NE index scans, one per value.
     * A single value becomes one NE index scan.
     */
    @SuppressWarnings("unchecked")
    private PhysicalNode transposeNinToAnd(LogicalFilter filter, SingleFieldIndex index, PlannerContext context) {
        List<BqlValue> values = (List<BqlValue>) filter.operand();

        // Single value optimization: just use NE directly
        if (values.size() == 1) {
            PhysicalFilter neFilter = new PhysicalFilter(
                    context.nextId(),
                    filter.selector(),
                    Operator.NE,
                    values.getFirst()
            );
            return new PhysicalIndexScan(context.nextId(), neFilter, index.definition());
        }

        // Multiple values: create PhysicalAnd with NE index scans for each value
        List<PhysicalNode> indexScans = new ArrayList<>(values.size());
        for (BqlValue value : values) {
            PhysicalFilter neFilter = new PhysicalFilter(
                    context.nextId(),
                    filter.selector(),
                    Operator.NE,
                    value
            );
            indexScans.add(new PhysicalIndexScan(context.nextId(), neFilter, index.definition()));
        }
        return new PhysicalAnd(context.nextId(), indexScans);
    }

    /**
     * Returns true if the operator supports index scan execution. IN and NIN return false here.
     * With a matching index, transposeFilter rewrites them earlier (NIN only on non-multi-key indexes).
     */
    private boolean isIndexableOperator(Operator op) {
        return switch (op) {
            case EQ, NE, GT, GTE, LT, LTE -> true;
            default -> false;
        };
    }

    /**
     * Returns true if the operand type(s) match the index type. Handles both single values and lists.
     */
    private boolean isOperandTypeMatch(Object operand, BsonType bsonType) {
        if (operand instanceof BqlValue bqlValue) {
            return isTypeMatch(bqlValue, bsonType);
        }
        if (operand instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof BqlValue bqlValue && !isTypeMatch(bqlValue, bsonType)) {
                    return false;
                }
            }
            return !list.isEmpty();
        }
        return false;
    }

    /**
     * Returns true if the query predicate type matches the index type,
     * including lossless numeric widening (e.g. INT32 predicate matches INT64 index).
     * NullVal matches any index type.
     */
    private boolean isTypeMatch(BqlValue bqlValue, BsonType bsonType) {
        if (bqlValue instanceof NullVal) {
            return true;
        }
        BsonType sourceType = bqlValueToBsonType(bqlValue);
        if (sourceType == null) {
            return false;
        }
        return NumericWidening.canWiden(sourceType, bsonType);
    }

    private boolean isCollationCompatible(Collation queryCollation, CompoundIndexDefinition definition) {
        if (queryCollation == null) {
            return true;
        }
        boolean hasStringField = definition.fields().stream()
                .anyMatch(f -> f.bsonType() == BsonType.STRING);
        if (!hasStringField) {
            return true;
        }
        return Objects.equals(queryCollation, definition.collation());
    }

    /**
     * Transposes a list of logical nodes into physical nodes.
     *
     * @param elemMatchSelector the selector from parent $elemMatch (null if not inside $elemMatch)
     */
    private List<PhysicalNode> transposeChildren(PlannerContext context, List<LogicalNode> children, String elemMatchSelector) {
        List<PhysicalNode> physicalChildren = new ArrayList<>(children.size());

        for (LogicalNode child : children) {
            physicalChildren.add(plan(context, child, elemMatchSelector));
        }

        return physicalChildren;
    }

    private record CompoundIndexMatchResult(
            CompoundIndexDefinition index,
            List<PhysicalFilter> matchedFilters,
            List<LogicalNode> remainingChildren
    ) {
    }
}
