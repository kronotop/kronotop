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
import com.kronotop.bucket.SortField;
import com.kronotop.bucket.bql.ast.*;
import com.kronotop.bucket.index.*;
import com.kronotop.bucket.planner.Operator;
import com.kronotop.bucket.planner.logical.*;
import org.bson.BsonType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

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

    // Returns true if a scan of the compound index with the given filters returns its entries in the
    // SORTBY order. An $in filter with one value counts as an EQ filter. An $in filter with two or
    // more values runs one scan per value, and the engine either runs the scans in the order of the
    // values or merges their entries.
    private boolean providesSortOrder(PlannerContext context, CompoundIndexDefinition definition, List<PhysicalFilter> filters) {
        Set<String> eqSelectors = new HashSet<>();
        String inSelector = null;
        for (PhysicalFilter filter : filters) {
            if (filter.op() == Operator.EQ || (filter.op() == Operator.IN && isSingleValue(filter.operand()))) {
                eqSelectors.add(filter.selector());
            } else if (filter.op() == Operator.IN) {
                inSelector = filter.selector();
            }
        }
        List<SortField> sortBy = context.getSortBy();
        if (inSelector == null) {
            return CompoundSortOrder.resolve(definition, eqSelectors, sortBy) != ScanDirection.NONE;
        }
        return CompoundSortOrder.resolvePerValue(definition, eqSelectors, inSelector, sortBy) != ScanDirection.NONE
                || CompoundSortOrder.resolveMerged(definition, eqSelectors, inSelector, sortBy) != ScanDirection.NONE;
    }

    private boolean isSingleValue(Object inOperand) {
        return ((List<?>) inOperand).size() == 1;
    }

    // Returns the position of the $in filter, or -1. A compound index match holds at most one.
    private int indexOfInFilter(List<PhysicalFilter> filters) {
        for (int i = 0; i < filters.size(); i++) {
            if (filters.get(i).op() == Operator.IN) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Returns the plan that scans a compound index with the filters matched to it. Without an $in
     * filter the plan is one scan. With an $in filter the plan is one scan for each value in the $in
     * list, joined by an OR: a $in [1, 2] becomes a = 1 OR a = 2.
     */
    private PhysicalNode transposeCompoundMatch(PlannerContext context, CompoundIndexMatchResult match) {
        int inFilterIdx = indexOfInFilter(match.matchedFilters);
        if (inFilterIdx < 0) {
            return new PhysicalCompoundIndexScan(context.nextId(), match.index, match.matchedFilters);
        }

        PhysicalFilter in = match.matchedFilters.get(inFilterIdx);
        return scanPerValue(context, in.selector(), in.operand(), eq -> {
            List<PhysicalFilter> filters = new ArrayList<>(match.matchedFilters);
            filters.set(inFilterIdx, eq);
            return new PhysicalCompoundIndexScan(context.nextId(), match.index, filters);
        });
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
            PhysicalNode compoundScan = transposeCompoundMatch(context, match);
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

            CompoundIndexMatchResult match = matchPrefix(context, children, definition, elemMatchSelector, true);
            if (hasInThatBreaksSortOrder(context, match)) {
                match = matchPrefix(context, children, definition, elemMatchSelector, false);
            }

            int minRequired = computeMinRequiredFilters(definition.fields(), match.matchedFilters);
            if (match.matchedFilters.size() >= minRequired && isBetterMatch(context, best, match.matchedFilters, definition)) {
                best = match;
            }
        }

        return best;
    }

    // Returns true if the query has SORTBY and the match has an $in filter whose scans do not
    // return the entries in the SORTBY order.
    //   a $in [1, 2] with an index on (a, b, c):
    //   - SORTBY a: false, the scans run in the order of the a values.
    //   - SORTBY b: false, the engine merges the scans by b.
    //   - SORTBY c: true. The caller matches again without the $in filter, so another index,
    //     such as one on c, can provide the order.
    private boolean hasInThatBreaksSortOrder(PlannerContext context, CompoundIndexMatchResult match) {
        return !context.getSortBy().isEmpty()
                && indexOfInFilter(match.matchedFilters) >= 0
                && !providesSortOrder(context, match.index, match.matchedFilters);
    }

    /**
     * Goes through the fields of a compound index from the left and collects the filters that a scan
     * of the index can use. It stops at the first field that has no filter, and before a second $in
     * filter. A field with a range filter is the last field it collects.
     *
     * @param withIn false to skip every $in filter
     */
    private CompoundIndexMatchResult matchPrefix(PlannerContext context, List<LogicalNode> children,
                                                 CompoundIndexDefinition definition, String elemMatchSelector,
                                                 boolean withIn) {
        List<PhysicalFilter> matchedFilters = new ArrayList<>();
        // Compared by identity: two filters with equal values are separate conditions
        Set<LogicalNode> matchedChildren = Collections.newSetFromMap(new IdentityHashMap<>());
        boolean hasIn = false;

        for (CompoundIndexField field : definition.fields()) {
            List<LogicalFilter> fieldMatches = findMatchingFilters(children, matchedChildren, field, elemMatchSelector, withIn);
            if (fieldMatches.isEmpty()) {
                break;
            }

            List<LogicalFilter> scanFilters = selectScanFilters(fieldMatches);
            boolean isIn = scanFilters.getFirst().op() == Operator.IN;
            // A match holds one $in. A second $in stays a residual filter.
            if (isIn && hasIn) {
                break;
            }
            hasIn = hasIn || isIn;

            boolean hasRange = false;
            for (LogicalFilter filter : scanFilters) {
                matchedChildren.add(filter);
                matchedFilters.add(new PhysicalFilter(
                        context.nextId(), filter.selector(), filter.op(), filter.operand()
                ));
                if (filter.op() != Operator.EQ && filter.op() != Operator.IN) {
                    hasRange = true;
                }
            }

            if (hasRange) {
                break;
            }
        }

        List<LogicalNode> remaining = new ArrayList<>();
        for (LogicalNode child : children) {
            if (!matchedChildren.contains(child)) {
                remaining.add(child);
            }
        }
        return new CompoundIndexMatchResult(definition, matchedFilters, remaining);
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
     * Picks the filters on one compound index field that the index scan uses: one EQ, or one
     * $in, or one lower bound and one upper bound. The other filters on the field stay as
     * residual filters.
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
        LogicalFilter in = null;
        boolean hasLower = false;
        boolean hasUpper = false;
        for (LogicalFilter filter : fieldMatches) {
            if (filter.op() == Operator.EQ) {
                return List.of(filter);
            }
            if (filter.op() == Operator.IN) {
                in = in == null ? filter : in;
                continue;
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
        return in != null ? List.of(in) : selected;
    }

    /**
     * Finds LogicalFilter children matching a compound index field by selector, operator, and type.
     */
    private List<LogicalFilter> findMatchingFilters(List<LogicalNode> children, Set<LogicalNode> alreadyMatched,
                                                    CompoundIndexField field, String elemMatchSelector,
                                                    boolean withIn) {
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
            if (filter.op() == Operator.IN && !withIn) {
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
            // Scalar array $elemMatch: use the $elemMatch selector directly
            return elemMatchSelector;
        }
        if (!filterSelector.contains(".")) {
            // Document array $elemMatch with a simple field name: combine with $elemMatch selector
            // e.g., elemMatchSelector="items", filterSelector="status" -> "items.status"
            return elemMatchSelector + "." + filterSelector;
        }
        // If filterSelector already contains a dot (nested path like "items.price"),
        // it's already fully qualified and shouldn't be combined
        return filterSelector;
    }

    private boolean isCompoundIndexableOperator(Operator op) {
        return switch (op) {
            case EQ, IN, GT, GTE, LT, LTE -> true;
            default -> false;
        };
    }

    /**
     * Converts a LogicalFilter to a physical node. The node is an index scan if the planner finds
     * an index for the filter, and a full scan otherwise.
     * <p>
     * The planner uses the single-field index on the filter's field if the operator can use an
     * index and the operand has the type of the index. If it cannot use that index, it uses a
     * compound index that has the field as its first field. With SORTBY, it tries a compound index
     * before the single-field index.
     * <p>
     * An $in filter on a field with a single-field index becomes one EQ index scan for each value
     * in the $in list, joined by an OR. A $nin filter becomes one NE index scan for each value,
     * joined by an AND, unless the index is multi-key.
     * <p>
     * Inside a scalar array $elemMatch the filter selector is empty, so the planner looks up the
     * index with the $elemMatch selector.
     *
     * @param elemMatchSelector the selector of the parent $elemMatch, or null if the filter is not inside one
     */
    private PhysicalNode transposeFilter(PlannerContext context, LogicalFilter filter, String elemMatchSelector) {
        // Build the index lookup selector based on $elemMatch context
        String indexLookupSelector = resolveSelector(filter.selector(), elemMatchSelector);
        SingleFieldIndex index = context.getMetadata().singleFieldIndexes().getIndex(indexLookupSelector, IndexSelectionPolicy.READ);

        if (index != null && !index.definition().supportsCollation(context.getCollation())) {
            index = null;
        }

        // Handle $in operator with index: transform to OR with multiple EQ index scans
        if (filter.op() == Operator.IN && index != null &&
                isOperandTypeMatch(filter.operand(), index.definition().bsonType())) {
            PhysicalNode compoundScan = compoundScanForSortBy(context, filter, elemMatchSelector);
            if (compoundScan != null) {
                return compoundScan;
            }
            SingleFieldIndexDefinition definition = index.definition();
            return scanPerValue(context, filter.selector(), filter.operand(),
                    eq -> new PhysicalIndexScan(context.nextId(), eq, definition));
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

        PhysicalNode compoundScan = compoundScanForSortBy(context, filter, elemMatchSelector);
        if (compoundScan != null) {
            return compoundScan;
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
                return transposeCompoundMatch(context, compoundMatch);
            }
        }

        // Fallback: full scan
        return new PhysicalFullScan(context.nextId(), node);
    }

    // Returns the compound index plan that a query with SORTBY takes before the single-field
    // index of the filter, or null.
    //   Index on (a, b):
    //   - a = 1, SORTBY b: the plan. An EQ filter takes every compound index match.
    //   - a > 1, SORTBY a, b: the plan. A range or $in filter needs two or more SORTBY fields
    //     and a match that provides that order.
    //   - a > 1, SORTBY a: null.
    //   - a $in [1, 2], SORTBY b: the plan. The single-field index on a cannot return the
    //     entries in b order.
    private PhysicalNode compoundScanForSortBy(PlannerContext context, LogicalFilter filter, String elemMatchSelector) {
        List<SortField> sortBy = context.getSortBy();
        if (sortBy.isEmpty() || !isCompoundIndexableOperator(filter.op())) {
            return null;
        }
        boolean isEq = filter.op() == Operator.EQ;
        boolean isInOnOtherField = filter.op() == Operator.IN
                && !sortBy.getFirst().field().equals(resolveSelector(filter.selector(), elemMatchSelector));
        if (sortBy.size() < 2 && !isEq && !isInOnOtherField) {
            return null;
        }
        CompoundIndexMatchResult match = tryCompoundIndexMatch(context, List.of(filter), elemMatchSelector);
        if (match == null) {
            return null;
        }
        // A $in match from tryCompoundIndexMatch always provides the SORTBY order
        boolean isRange = !isEq && filter.op() != Operator.IN;
        if (isRange && !providesSortOrder(context, match.index, match.matchedFilters)) {
            return null;
        }
        return transposeCompoundMatch(context, match);
    }

    /**
     * Rewrites an $in filter as one scan for each value in its list. A list with one value becomes
     * that one scan. A list with more values becomes a PhysicalOr of the scans.
     *
     * @param selector  the selector of the $in filter
     * @param inOperand the values of the $in filter
     * @param scanOf    a function that gets the EQ filter of one value and returns the scan for it
     */
    @SuppressWarnings("unchecked")
    private PhysicalNode scanPerValue(PlannerContext context, String selector, Object inOperand,
                                      Function<PhysicalFilter, PhysicalNode> scanOf) {
        List<PhysicalNode> scans = new ArrayList<>();
        for (BqlValue value : (List<BqlValue>) inOperand) {
            scans.add(scanOf.apply(new PhysicalFilter(context.nextId(), selector, Operator.EQ, value)));
        }
        return isSingleValue(inOperand) ? scans.getFirst() : new PhysicalOr(context.nextId(), scans);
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
