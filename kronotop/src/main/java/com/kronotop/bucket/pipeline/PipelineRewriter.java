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

import com.kronotop.bucket.Collation;
import com.kronotop.bucket.SortField;
import com.kronotop.bucket.index.CompoundIndexDefinition;
import com.kronotop.bucket.index.CompoundSortOrder;
import com.kronotop.bucket.index.IndexSelectionPolicy;
import com.kronotop.bucket.index.PrimaryIndex;
import com.kronotop.bucket.index.ScanDirection;
import com.kronotop.bucket.index.SingleFieldIndex;
import com.kronotop.bucket.index.SingleFieldIndexDefinition;
import com.kronotop.bucket.index.SingleFieldSortOrder;
import com.kronotop.bucket.planner.Operator;
import com.kronotop.bucket.planner.physical.PhysicalAnd;
import com.kronotop.bucket.planner.physical.PhysicalCompoundIndexScan;
import com.kronotop.bucket.planner.physical.PhysicalElemMatch;
import com.kronotop.bucket.planner.physical.PhysicalFalse;
import com.kronotop.bucket.planner.physical.PhysicalFilter;
import com.kronotop.bucket.planner.physical.PhysicalFullScan;
import com.kronotop.bucket.planner.physical.PhysicalIndexIntersection;
import com.kronotop.bucket.planner.physical.PhysicalIndexScan;
import com.kronotop.bucket.planner.physical.PhysicalNode;
import com.kronotop.bucket.planner.physical.PhysicalNot;
import com.kronotop.bucket.planner.physical.PhysicalOr;
import com.kronotop.bucket.planner.physical.PhysicalRangeScan;
import com.kronotop.bucket.planner.physical.PhysicalTrue;
import com.kronotop.bucket.planner.physical.PlannerContext;
import org.bson.BsonType;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Rewrites a physical plan ({@link PhysicalNode} tree) into an executable pipeline plan
 * ({@link PipelineNode} tree).
 * <p>
 * A plan reads one access path and filters the rest. This class picks the access path: the scan
 * that drives an AND, the branches of an OR, or the index of an {@code $elemMatch}. Every other
 * condition becomes a residual filter built by {@link ResidualPredicateBuilder}.
 */
public class PipelineRewriter {

    /**
     * Rewrites each node into the pipeline node it would use on its own, keeping the order.
     */
    private static List<PipelineNode> rewriteAll(PlannerContext ctx, PipelineContext pipelineCtx, List<PhysicalNode> nodes) {
        List<PipelineNode> rewritten = new ArrayList<>(nodes.size());
        for (PhysicalNode node : nodes) {
            rewritten.add(rewrite(ctx, pipelineCtx, node));
        }
        return rewritten;
    }

    /**
     * Rewrites an AND. One child drives the scan and the other children filter its results. A union
     * gets the filter on each child. Without an indexed child, one full scan tests every condition.
     * <p>
     * Example: {@code $and: [{role: {$in: [admin, editor]}}, {status: active}]} with an index on role becomes
     * {@code UnionNode([IndexScan(role=admin) -> TransformWithResidualPredicate(status=active),
     * IndexScan(role=editor) -> TransformWithResidualPredicate(status=active)])}.
     *
     * @param id the ID of the full scan node when no child is indexed
     */
    private static PipelineNode rewriteAnd(PlannerContext ctx, PipelineContext pipelineCtx, int id, List<PhysicalNode> children) {
        List<PipelineNode> candidates = rewriteAll(ctx, pipelineCtx, children);
        PipelineNode drivingScan = selectDrivingScan(ctx, pipelineCtx, candidates);
        if (drivingScan == null) {
            return new FullScanNode(id, getPrimaryIndexDefinition(ctx), ResidualPredicateBuilder.and(ctx, pipelineCtx, children));
        }

        List<PhysicalNode> filters = new ArrayList<>();
        for (int i = 0; i < children.size(); i++) {
            if (candidates.get(i) != drivingScan) {
                filters.add(children.get(i));
            }
        }
        if (filters.isEmpty()) {
            return drivingScan;
        }
        return attachResidualPredicate(ctx, drivingScan, ResidualPredicateBuilder.and(ctx, pipelineCtx, filters));
    }

    // Rewrites an OR into one of four nodes:
    //   - OrderedConcatNode or OrderedMergeNode: with SORTBY, the branches can scan one index for
    //     different values of one field. An $in filter gives such branches: a $in [1, 2] becomes
    //     the scans a = 1 and a = 2. If these scans can return the SORTBY order, an ordered concat
    //     runs them in the order of the values, and an ordered merge merges their entries in the
    //     SORTBY order.
    //   - One full scan that tests every condition, if no branch can use an index.
    //   - UnionNode in all other cases. The children of a nested union move up to the top level,
    //     and the branches that need a full scan share one full scan.
    //   $or: [{role: {$in: [admin, editor]}}, {status: active}] with an index on role becomes
    //   UnionNode([IndexScan(role=admin), IndexScan(role=editor), FullScan(status=active)]).
    private static PipelineNode rewriteOr(PlannerContext ctx, PipelineContext pipelineCtx, PhysicalOr or) {
        List<PhysicalNode> children = or.children();
        List<PipelineNode> candidates = rewriteAll(ctx, pipelineCtx, children);
        LogicalNode ordered = orderedBranches(ctx, candidates);
        if (ordered != null) {
            return ordered;
        }

        List<PipelineNode> branches = new ArrayList<>();
        List<PipelineNode> fullScanNodes = new ArrayList<>();
        List<PhysicalNode> fullScanConditions = new ArrayList<>();
        for (int i = 0; i < children.size(); i++) {
            PipelineNode candidate = candidates.get(i);
            if (candidate instanceof FullScanNode) {
                fullScanNodes.add(candidate);
                fullScanConditions.add(children.get(i));
            } else if (candidate instanceof UnionNode unionNode) {
                branches.addAll(unionBranches(ctx, unionNode));
            } else {
                branches.add(candidate);
            }
        }

        if (branches.isEmpty()) {
            return new FullScanNode(or.id(), getPrimaryIndexDefinition(ctx), ResidualPredicateBuilder.build(ctx, pipelineCtx, or));
        }
        if (fullScanNodes.size() == 1) {
            branches.add(fullScanNodes.getFirst());
        } else if (fullScanNodes.size() > 1) {
            ResidualPredicateNode predicate = ResidualPredicateBuilder.or(ctx, pipelineCtx, fullScanConditions);
            branches.add(new FullScanNode(ctx.nextId(), getPrimaryIndexDefinition(ctx), predicate));
        }
        return new UnionNode(ctx.nextId(), branches);
    }

    // Returns the branches of a union. If the union has its own filter, each branch gets it.
    private static List<PipelineNode> unionBranches(PlannerContext ctx, UnionNode unionNode) {
        if (!(unionNode.next() instanceof TransformWithResidualPredicateNode transform)) {
            return unionNode.children();
        }
        List<PipelineNode> branches = new ArrayList<>();
        for (PipelineNode child : unionNode.children()) {
            branches.add(attachResidualPredicate(ctx, child, transform.predicate()));
        }
        return branches;
    }

    // Returns a node that reads the branches of an OR in the SORTBY order, or null if the branches
    // cannot be read in that order. An ordered concat runs the branches one after the other,
    // sorted by their values each time the query runs. An ordered merge reads every branch in
    // each round and merges their entries.
    //   Index on (a, b), branches a = 1 and a = 2:
    //   - SORTBY a or SORTBY a, b: ordered concat.
    //   - SORTBY b: ordered merge.
    private static LogicalNode orderedBranches(PlannerContext ctx, List<PipelineNode> branches) {
        List<SortField> sortBy = ctx.getSortBy();
        if (sortBy.isEmpty()) {
            return null;
        }
        SortField firstSortField = sortBy.getFirst();
        // Every branch scans an index on the same field, so the first branch answers for all
        if (isAllEqScansOnField(branches, firstSortField.field()) && providesSortOrder(branches.getFirst(), sortBy)) {
            return new OrderedConcatNode(ctx.nextId(), branches, firstSortField.field());
        }
        String valueField = compoundValueField(branches);
        if (valueField == null) {
            return null;
        }
        CompoundIndexScanNode firstBranch = (CompoundIndexScanNode) branches.getFirst();
        // The EQ filters on the other fields are the same in every branch
        Set<String> eqSelectors = firstBranch.eqSelectors();
        eqSelectors.remove(valueField);
        if (CompoundSortOrder.resolvePerValue(firstBranch.indexDefinition(), eqSelectors, valueField, sortBy) != ScanDirection.NONE) {
            return new OrderedConcatNode(ctx.nextId(), branches, valueField);
        }
        if (CompoundSortOrder.resolveMerged(firstBranch.indexDefinition(), eqSelectors, valueField, sortBy) != ScanDirection.NONE) {
            return new OrderedMergeNode(ctx.nextId(), branches, valueField);
        }
        return null;
    }

    // Returns the field whose EQ value is the only difference between the nodes, or null if the
    // nodes are not scans of one compound index that differ in one EQ value.
    private static String compoundValueField(List<PipelineNode> children) {
        if (children.isEmpty() || !(children.getFirst() instanceof CompoundIndexScanNode first)) return null;
        for (CompoundIndexScanNode.CompoundIndexScanFilter filter : first.filters()) {
            if (filter.op() == Operator.EQ && isSameCompoundScanPerValue(children, first, filter.selector())) {
                return filter.selector();
            }
        }
        return null;
    }

    // Returns true if every node is an EQ index scan on the field with no filter attached.
    private static boolean isAllEqScansOnField(List<PipelineNode> children, String field) {
        for (PipelineNode child : children) {
            if (!(child instanceof IndexScanNode scanNode)) return false;
            if (scanNode.next() != null) return false;
            if (!scanNode.getIndexDefinition().selector().equals(field)) return false;
            if (scanNode.predicate().op() != Operator.EQ) return false;
        }
        return !children.isEmpty();
    }

    // Returns true if every node scans the same compound index and the nodes differ only in the
    // value of their EQ filter on the field.
    //   Index on (a, b), field a:
    //   - (a = 1, b = 5) and (a = 2, b = 5): true.
    //   - (a = 1, b = 5) and (a = 1, b = 6): false, the nodes also differ in b.
    private static boolean isSameCompoundScanPerValue(List<PipelineNode> children, CompoundIndexScanNode first, String field) {
        List<CompoundIndexScanNode.CompoundIndexScanFilter> sharedFilters = filtersWithoutEqOn(first, field);
        if (sharedFilters == null) return false;
        for (PipelineNode child : children) {
            if (!(child instanceof CompoundIndexScanNode scanNode)) return false;
            if (scanNode.next() != null) return false;
            if (!scanNode.indexDefinition().name().equals(first.indexDefinition().name())) return false;
            if (!sharedFilters.equals(filtersWithoutEqOn(scanNode, field))) return false;
        }
        return true;
    }

    // Returns the filters of the scan without its EQ filter on the field, or null if it has none.
    private static List<CompoundIndexScanNode.CompoundIndexScanFilter> filtersWithoutEqOn(CompoundIndexScanNode scanNode, String field) {
        CompoundIndexScanNode.CompoundIndexScanFilter eqFilter = scanNode.eqFilter(field);
        if (eqFilter == null) {
            return null;
        }
        List<CompoundIndexScanNode.CompoundIndexScanFilter> filters = new ArrayList<>(scanNode.filters());
        filters.remove(eqFilter);
        return filters;
    }

    /**
     * Returns the node that an AND scans, or null if no node uses an index. A node that provides the
     * SORTBY order always wins, because any other scan breaks that order. Otherwise
     * {@link SelectivityEstimator} picks the most selective indexed node.
     */
    private static PipelineNode selectDrivingScan(PlannerContext ctx, PipelineContext pipelineCtx, List<PipelineNode> nodes) {
        List<PipelineNode> indexedNodes = new ArrayList<>();
        for (PipelineNode node : nodes) {
            if (usesIndex(node)) {
                indexedNodes.add(node);
            }
        }
        if (indexedNodes.isEmpty()) {
            return null;
        }

        PipelineNode sortProvider = findSortProvider(ctx, nodes);
        if (sortProvider != null) {
            return sortProvider;
        }
        return indexedNodes.size() == 1
                ? indexedNodes.getFirst()
                : SelectivityEstimator.estimate(ctx, pipelineCtx, indexedNodes);
    }

    private static boolean usesIndex(PipelineNode node) {
        return node instanceof IndexScanNode || node instanceof RangeScanNode
                || node instanceof CompoundIndexScanNode
                || node instanceof UnionNode || node instanceof OrderedConcatNode
                || node instanceof OrderedMergeNode;
    }

    // Returns the first node that returns its entries in the SORTBY order, or null if there is none.
    private static PipelineNode findSortProvider(PlannerContext ctx, List<PipelineNode> nodes) {
        List<SortField> sortBy = ctx.getSortBy();
        if (sortBy.isEmpty()) {
            return null;
        }
        for (PipelineNode node : nodes) {
            if (providesSortOrder(node, sortBy)) {
                return node;
            }
        }
        return null;
    }

    // Returns true if the scan returns its entries in the SORTBY order.
    static boolean providesSortOrder(PipelineNode node, List<SortField> sortBy) {
        return switch (node) {
            case CompoundIndexScanNode scan -> scan.sortOrder(sortBy) != ScanDirection.NONE;
            // A full scan reads the primary index, so it provides the order for SORTBY _id.
            case ScanNode scan when scan.getIndexDefinition() instanceof SingleFieldIndexDefinition index ->
                    SingleFieldSortOrder.resolve(index, sortBy) != ScanDirection.NONE;
            // An ordered concat and an ordered merge are built only when they provide the SORTBY order.
            case OrderedConcatNode ignored -> true;
            case OrderedMergeNode ignored -> true;
            default -> false;
        };
    }

    /**
     * Attaches a residual filter to a node. A union gets the filter on each branch, so each branch
     * filters before the union collects. A node that already has a filter gets both filters on a
     * copy of the node.
     */
    private static PipelineNode attachResidualPredicate(PlannerContext ctx, PipelineNode node, ResidualPredicateNode predicate) {
        if (node instanceof UnionNode unionNode) {
            List<PipelineNode> filteredBranches = new ArrayList<>();
            for (PipelineNode branch : unionBranches(ctx, unionNode)) {
                filteredBranches.add(attachResidualPredicate(ctx, branch, predicate));
            }
            return new UnionNode(unionNode.id(), filteredBranches);
        }

        if (node.next() instanceof TransformWithResidualPredicateNode existingTransform) {
            ResidualPredicateNode merged = new ResidualAndNode(List.of(existingTransform.predicate(), predicate));
            // Create a new scan node with merged predicate (can't modify existing chain)
            TransformWithResidualPredicateNode mergedNode = new TransformWithResidualPredicateNode(ctx.nextId(), merged);
            return reconnectWithNewTransform(ctx, node, mergedNode);
        }

        // No existing chain, connect directly
        node.connectNext(new TransformWithResidualPredicateNode(ctx.nextId(), predicate));
        return node;
    }

    private static PipelineNode reconnectWithNewTransform(PlannerContext ctx, PipelineNode scanNode, TransformWithResidualPredicateNode newTransform) {
        // Create a fresh copy of the scan node and connect the new transform
        if (scanNode instanceof IndexScanNode indexScan) {
            IndexScanNode newNode = new IndexScanNode(ctx.nextId(), indexScan.getIndexDefinition(), indexScan.predicate());
            newNode.connectNext(newTransform);
            return newNode;
        } else if (scanNode instanceof RangeScanNode rangeScan) {
            RangeScanNode newNode = new RangeScanNode(ctx.nextId(), rangeScan.getIndexDefinition(), rangeScan.predicate());
            newNode.connectNext(newTransform);
            return newNode;
        } else if (scanNode instanceof CompoundIndexScanNode compoundScan) {
            CompoundIndexScanNode newNode = new CompoundIndexScanNode(
                    ctx.nextId(), compoundScan.indexDefinition(), compoundScan.filters());
            newNode.connectNext(newTransform);
            return newNode;
        }
        throw new IllegalStateException("Cannot merge residual predicates on " + scanNode.getClass().getSimpleName());
    }

    /**
     * Rewrites a physical plan into one full scan that tests every condition of the plan. The
     * scan uses no bucket index, whatever index the physical plan chose.
     *
     * @param ctx         the planner context containing bucket metadata and ID generator
     * @param pipelineCtx the pipeline context for parameter binding
     * @param plan        the physical execution plan to rewrite
     * @return the full scan, or {@code null} if the query matches nothing
     */
    public static FullScanNode rewriteAsFullScan(PlannerContext ctx, PipelineContext pipelineCtx, PhysicalNode plan) {
        if (plan instanceof PhysicalFalse) {
            return null;
        }
        ResidualPredicateNode predicate = ResidualPredicateBuilder.build(ctx, pipelineCtx, plan);
        return new FullScanNode(ctx.nextId(), getPrimaryIndexDefinition(ctx), predicate);
    }

    /**
     * Rewrites a physical plan into a pipeline plan.
     * <p>
     * {@code $not} cannot use an index, so {@link PhysicalNot} becomes a full scan with a negated
     * residual predicate. {@link PhysicalTrue} scans the sortBy index when one exists.
     *
     * @param ctx         the planner context containing bucket metadata and ID generator
     * @param pipelineCtx the pipeline context for parameter binding
     * @param plan        the physical execution plan to rewrite
     * @return the pipeline plan, or {@code null} if the query matches nothing
     * @throws IllegalStateException if the physical node contains an invalid state or unsupported type
     */
    public static PipelineNode rewrite(PlannerContext ctx, PipelineContext pipelineCtx, PhysicalNode plan) {
        assert ctx.getMetadata() != null : "Bucket metadata must be provided for query planning";
        return switch (plan) {
            case PhysicalAnd physicalAnd -> rewriteAnd(ctx, pipelineCtx, physicalAnd.id(), physicalAnd.children());
            case PhysicalIndexScan indexScan -> {
                PhysicalNode physicalNode = indexScan.node();
                if (!(physicalNode instanceof PhysicalFilter(
                        int id, String selector, Operator op, Object operand
                ))) {
                    throw new IllegalStateException("PhysicalNode must be a PhysicalFilter instance");
                }
                Operand wrappedOperand = ResidualPredicateBuilder.wrapOperand(pipelineCtx, id, 0, operand);
                IndexScanPredicate predicate = new IndexScanPredicate(id, selector, op, wrappedOperand);
                yield new IndexScanNode(indexScan.id(), indexScan.index(), predicate);
            }
            case PhysicalFullScan fullScan -> {
                PhysicalNode physicalNode = fullScan.node();
                if (!(physicalNode instanceof PhysicalFilter(
                        int id, String selector, Operator op, Object operand
                ))) {
                    throw new IllegalStateException("PhysicalNode must be a PhysicalFilter instance");
                }
                Operand wrappedOperand = ResidualPredicateBuilder.wrapOperand(pipelineCtx, id, 0, operand);
                ResidualPredicate predicate = new ResidualPredicate(id, selector, op, wrappedOperand,
                        CollationResolver.resolve(ctx.getMetadata(), selector, ctx.getCollation()));
                FullScanNode fullScanNode = new FullScanNode(id, getPrimaryIndexDefinition(ctx), predicate);
                Collation queryCollation = ctx.getCollation();
                if (queryCollation != null) {
                    SingleFieldIndex selectorIndex = ctx.getMetadata().singleFieldIndexes().getIndex(selector, IndexSelectionPolicy.READ);
                    if (selectorIndex != null
                            && selectorIndex.definition().bsonType() == BsonType.STRING
                            && !Objects.equals(queryCollation, selectorIndex.definition().collation())) {
                        fullScanNode.setCollationMismatch(true);
                        fullScanNode.setRejectedIndex(selectorIndex.definition().name());
                    }
                }
                yield fullScanNode;
            }
            case PhysicalRangeScan rangeScan -> new RangeScanNode(
                    rangeScan.id(), rangeScan.index(), ResidualPredicateBuilder.rangeScanPredicate(pipelineCtx, rangeScan));
            case PhysicalFalse ignored -> null; // matches nothing
            case PhysicalOr physicalOr -> rewriteOr(ctx, pipelineCtx, physicalOr);
            case PhysicalTrue catchAll -> rewritePhysicalTrue(ctx, catchAll);
            case PhysicalIndexIntersection intersection -> {
                // An intersection is an AND of EQ index scans, one for each filter
                List<PhysicalNode> scans = new ArrayList<>();
                for (int i = 0; i < intersection.filters().size(); i++) {
                    scans.add(new PhysicalIndexScan(ctx.nextId(), intersection.filters().get(i), intersection.indexes().get(i)));
                }
                yield rewriteAnd(ctx, pipelineCtx, intersection.id(), scans);
            }
            case PhysicalCompoundIndexScan compoundScan -> {
                CompoundIndexDefinition definition = compoundScan.index();
                List<CompoundIndexScanNode.CompoundIndexScanFilter> scanFilters = new ArrayList<>();
                for (PhysicalFilter filter : compoundScan.filters()) {
                    Operand wrappedOperand = ResidualPredicateBuilder.wrapOperand(pipelineCtx, filter.id(), 0, filter.operand());
                    BsonType bsonType = definition.field(filter.selector()).bsonType();
                    scanFilters.add(new CompoundIndexScanNode.CompoundIndexScanFilter(
                            filter.selector(), filter.op(), wrappedOperand, bsonType));
                }
                yield new CompoundIndexScanNode(ctx.nextId(), definition, scanFilters);
            }
            case PhysicalElemMatch elemMatch -> rewriteElemMatch(ctx, pipelineCtx, elemMatch);
            // $not cannot use indexes directly, so always use a full scan
            case PhysicalNot not -> new FullScanNode(
                    not.id(), getPrimaryIndexDefinition(ctx), ResidualPredicateBuilder.build(ctx, pipelineCtx, not));
            default -> throw new IllegalStateException("Unexpected PhysicalNode: " + plan);
        };
    }

    /**
     * Rewrites a filter that matches every document. If the sortBy field has an index, it returns a
     * full range scan on that index, so the results come in sort order. Otherwise, it returns a full
     * scan.
     */
    private static PipelineNode rewritePhysicalTrue(PlannerContext ctx, PhysicalTrue node) {
        String sortByField = ctx.getSortByField();
        if (sortByField != null && ctx.getMetadata() != null) {
            SingleFieldIndex index = ctx.getMetadata().singleFieldIndexes().getIndex(sortByField, IndexSelectionPolicy.READ);
            // An index with another collation returns the entries in another order
            if (index != null && index.definition().supportsCollation(ctx.getCollation())) {
                // Create a full range scan on the sortBy index to preserve ordering
                RangeScanPredicate predicate = new RangeScanPredicate(
                        sortByField,
                        null,  // no lower bound
                        null,  // no upper bound
                        true,  // includeLower (doesn't matter when null)
                        true   // includeUpper (doesn't matter when null)
                );
                return new RangeScanNode(node.id(), index.definition(), predicate);
            }
        }
        return new FullScanNode(node.id(), getPrimaryIndexDefinition(ctx), new AlwaysTruePredicate());
    }

    /**
     * Rewrites an {@code $elemMatch}. If its sub-plan can use an index, that index is scanned and
     * the {@code $elemMatch} filters the results. Otherwise, a full scan is used. The index scan keeps
     * no filter of its own, because the {@code $elemMatch} filter already holds every condition of
     * the sub-plan.
     */
    private static PipelineNode rewriteElemMatch(PlannerContext ctx, PipelineContext pipelineCtx, PhysicalElemMatch elemMatch) {
        ResidualPredicateNode elemMatchPredicate = ResidualPredicateBuilder.build(ctx, pipelineCtx, elemMatch);
        if (hasIndexedSubPlan(elemMatch.subPlan())) {
            PipelineNode subPlanNode = rewrite(ctx, pipelineCtx, elemMatch.subPlan());
            if (usesSelectiveSecondaryIndex(subPlanNode)) {
                PipelineNode scan = withoutResidualPredicates(ctx, subPlanNode);
                scan.connectNext(new TransformWithResidualPredicateNode(ctx.nextId(), elemMatchPredicate));
                return scan;
            }
        }
        return new FullScanNode(elemMatch.id(), getPrimaryIndexDefinition(ctx), elemMatchPredicate);
    }

    /**
     * Returns true if a {@link PhysicalElemMatch} sub-plan can use an index. An AND needs at least
     * one indexed child, and an OR needs all of its children indexed.
     */
    private static boolean hasIndexedSubPlan(PhysicalNode subPlan) {
        if (subPlan instanceof PhysicalIndexScan ||
                subPlan instanceof PhysicalRangeScan ||
                subPlan instanceof PhysicalIndexIntersection) {
            return true;
        }
        // Handle case where subPlan is PhysicalAnd containing indexed nodes
        // (e.g., $elemMatch with multiple conditions that got consolidated into a range scan)
        if (subPlan instanceof PhysicalAnd and) {
            return and.children().stream().anyMatch(PipelineRewriter::hasIndexedSubPlan);
        }
        // Handle case where subPlan is PhysicalOr containing indexed nodes
        // (e.g., $in operator transformed to OR with multiple index scans)
        if (subPlan instanceof PhysicalOr or) {
            return or.children().stream().allMatch(PipelineRewriter::hasIndexedSubPlan);
        }
        // A nested $elemMatch can use the index of its own sub-plan
        if (subPlan instanceof PhysicalElemMatch elemMatch) {
            return hasIndexedSubPlan(elemMatch.subPlan());
        }
        return false;
    }

    /**
     * Returns true if the node is an index scan, a range scan, or a {@link UnionNode} whose children
     * all meet this condition.
     */
    private static boolean usesSelectiveSecondaryIndex(PipelineNode node) {
        if (node instanceof IndexScanNode || node instanceof RangeScanNode) {
            return true;
        }
        // UnionNode from $in operator - check if all children use selective indexes
        if (node instanceof UnionNode unionNode) {
            return unionNode.children().stream()
                    .allMatch(PipelineRewriter::usesSelectiveSecondaryIndex);
        }
        return false;
    }

    /**
     * Returns a copy of an index scan, a range scan or a union of them without residual filters.
     *
     * @throws IllegalStateException if the node has another type
     */
    private static PipelineNode withoutResidualPredicates(PlannerContext ctx, PipelineNode node) {
        return switch (node) {
            case IndexScanNode indexScan ->
                    new IndexScanNode(ctx.nextId(), indexScan.getIndexDefinition(), indexScan.predicate());
            case RangeScanNode rangeScan ->
                    new RangeScanNode(ctx.nextId(), rangeScan.getIndexDefinition(), rangeScan.predicate());
            case UnionNode unionNode -> {
                List<PipelineNode> branches = new ArrayList<>();
                for (PipelineNode child : unionNode.children()) {
                    branches.add(withoutResidualPredicates(ctx, child));
                }
                yield new UnionNode(ctx.nextId(), branches);
            }
            default -> throw new IllegalStateException("Cannot copy " + node.getClass().getSimpleName()
                    + " without residual predicates");
        };
    }

    /**
     * Returns the definition of the primary index.
     */
    private static SingleFieldIndexDefinition getPrimaryIndexDefinition(PlannerContext ctx) {
        SingleFieldIndex index = ctx.getMetadata().singleFieldIndexes().getIndex(PrimaryIndex.SELECTOR, IndexSelectionPolicy.READ);
        return index.definition();
    }
}