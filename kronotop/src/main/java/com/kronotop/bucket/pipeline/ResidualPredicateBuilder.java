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

import com.kronotop.bucket.bql.ast.BooleanVal;
import com.kronotop.bucket.bql.ast.BqlValue;
import com.kronotop.bucket.bql.ast.Int32Val;
import com.kronotop.bucket.planner.Operator;
import com.kronotop.bucket.planner.physical.*;

import java.util.ArrayList;
import java.util.List;

/**
 * Converts a physical plan into a residual predicate that matches the same documents. It builds
 * no scan node and does not look at SORTBY.
 */
final class ResidualPredicateBuilder {

    private ResidualPredicateBuilder() {
    }

    /**
     * Converts a physical node and its children into one residual predicate.
     *
     * @param ctx         the planner context with the bucket metadata and the query collation
     * @param pipelineCtx the pipeline context that binds operands to parameters
     * @param node        the physical node to convert
     * @return the residual predicate
     * @throws IllegalStateException if the node is a {@link PhysicalFalse} that is not the child of a NOT
     */
    static ResidualPredicateNode build(PlannerContext ctx, PipelineContext pipelineCtx, PhysicalNode node) {
        return switch (node) {
            case PhysicalFilter filter -> filterPredicate(ctx, pipelineCtx, filter);
            case PhysicalFullScan fullScan -> build(ctx, pipelineCtx, fullScan.node());
            case PhysicalIndexScan indexScan -> build(ctx, pipelineCtx, indexScan.node());
            case PhysicalRangeScan rangeScan -> rangePredicate(ctx, rangeScanPredicate(pipelineCtx, rangeScan));
            case PhysicalCompoundIndexScan compoundScan ->
                    new ResidualAndNode(filterPredicates(ctx, pipelineCtx, compoundScan.filters()));
            case PhysicalIndexIntersection intersection ->
                    new ResidualAndNode(filterPredicates(ctx, pipelineCtx, intersection.filters()));
            case PhysicalAnd and -> and(ctx, pipelineCtx, and.children());
            case PhysicalOr or -> or(ctx, pipelineCtx, or.children());
            case PhysicalNot not -> negate(ctx, pipelineCtx, not);
            case PhysicalElemMatch elemMatch -> new ResidualElemMatchNode(
                    elemMatch.selector(), build(ctx, pipelineCtx, elemMatch.subPlan()), elemMatch.form());
            case PhysicalTrue ignored -> new AlwaysTruePredicate();
            case PhysicalFalse ignored ->
                    throw new IllegalStateException("PhysicalFalse cannot be converted to a residual predicate");
        };
    }

    /**
     * Returns a predicate that matches a document if every node matches it.
     *
     * @param ctx         the planner context with the bucket metadata and the query collation
     * @param pipelineCtx the pipeline context that binds operands to parameters
     * @param nodes       the physical nodes to convert
     * @return the residual predicate
     */
    static ResidualPredicateNode and(PlannerContext ctx, PipelineContext pipelineCtx, List<PhysicalNode> nodes) {
        return new ResidualAndNode(buildAll(ctx, pipelineCtx, nodes));
    }

    /**
     * Returns a predicate that matches a document if at least one node matches it.
     *
     * @param ctx         the planner context with the bucket metadata and the query collation
     * @param pipelineCtx the pipeline context that binds operands to parameters
     * @param nodes       the physical nodes to convert
     * @return the residual predicate
     */
    static ResidualPredicateNode or(PlannerContext ctx, PipelineContext pipelineCtx, List<PhysicalNode> nodes) {
        return new ResidualOrNode(buildAll(ctx, pipelineCtx, nodes));
    }

    private static List<ResidualPredicateNode> buildAll(PlannerContext ctx, PipelineContext pipelineCtx, List<PhysicalNode> nodes) {
        List<ResidualPredicateNode> predicates = new ArrayList<>(nodes.size());
        for (PhysicalNode node : nodes) {
            predicates.add(build(ctx, pipelineCtx, node));
        }
        return predicates;
    }

    private static List<ResidualPredicateNode> filterPredicates(PlannerContext ctx, PipelineContext pipelineCtx, List<PhysicalFilter> filters) {
        List<ResidualPredicateNode> predicates = new ArrayList<>(filters.size());
        for (PhysicalFilter filter : filters) {
            predicates.add(filterPredicate(ctx, pipelineCtx, filter));
        }
        return predicates;
    }

    private static ResidualPredicate filterPredicate(PlannerContext ctx, PipelineContext pipelineCtx, PhysicalFilter filter) {
        Operand operand = wrapOperand(pipelineCtx, filter.id(), 0, filter.operand());
        return new ResidualPredicate(filter.id(), filter.selector(), filter.op(), operand,
                CollationResolver.resolve(ctx.getMetadata(), filter.selector(), ctx.getCollation()));
    }

    // NOT(FALSE) matches every document.
    private static ResidualPredicateNode negate(PlannerContext ctx, PipelineContext pipelineCtx, PhysicalNot not) {
        if (not.child() instanceof PhysicalFalse) {
            return new AlwaysTruePredicate();
        }
        return new ResidualNotNode(build(ctx, pipelineCtx, not.child()));
    }

    /**
     * Returns the scan predicate of a range scan with its bounds bound to parameters.
     *
     * @param pipelineCtx the pipeline context that binds operands to parameters
     * @param rangeScan   the physical range scan
     * @return the range scan predicate
     */
    static RangeScanPredicate rangeScanPredicate(PipelineContext pipelineCtx, PhysicalRangeScan rangeScan) {
        Operand lowerBound = rangeScan.lowerBound() != null
                ? wrapOperand(pipelineCtx, rangeScan.id(), 0, rangeScan.lowerBound())
                : null;
        Operand upperBound = rangeScan.upperBound() != null
                ? wrapOperand(pipelineCtx, rangeScan.id(), rangeScan.lowerBound() != null ? 1 : 0, rangeScan.upperBound())
                : null;
        return new RangeScanPredicate(
                rangeScan.selector(),
                lowerBound,
                upperBound,
                rangeScan.includeLower(),
                rangeScan.includeUpper()
        );
    }

    // Converts a range scan predicate into an AND of a lower bound check (GT or GTE) and an upper
    // bound check (LT or LTE).
    private static ResidualPredicateNode rangePredicate(PlannerContext ctx, RangeScanPredicate predicate) {
        List<ResidualPredicateNode> children = new ArrayList<>();

        Operator lowerBoundOp = Operator.GT;
        if (predicate.includeLower()) {
            lowerBoundOp = Operator.GTE;
        }
        children.add(new ResidualPredicate(ctx.nextId(), predicate.selector(), lowerBoundOp, predicate.lowerBound(),
                CollationResolver.resolve(ctx.getMetadata(), predicate.selector(), ctx.getCollation())));

        Operator upperBoundOp = Operator.LT;
        if (predicate.includeUpper()) {
            upperBoundOp = Operator.LTE;
        }
        children.add(new ResidualPredicate(ctx.nextId(), predicate.selector(), upperBoundOp, predicate.upperBound(),
                CollationResolver.resolve(ctx.getMetadata(), predicate.selector(), ctx.getCollation())));

        return new ResidualAndNode(children);
    }

    /**
     * Wraps an operand from the physical plan into an {@link Operand}. It returns a parameter
     * reference if the node has a parameter binding, otherwise a literal. List operands, for
     * {@code $in}, {@code $nin} and {@code $all}, become list operands.
     *
     * @param pipelineCtx the pipeline context that holds the parameter bindings
     * @param nodeId      the ID of the physical node that owns the operand
     * @param occurrence  the position of the operand in the node: 0, or 1 for the upper bound of a
     *                    range with both bounds
     * @param operand     the operand from the physical plan
     * @return the wrapped operand
     */
    @SuppressWarnings("unchecked")
    static Operand wrapOperand(PipelineContext pipelineCtx, int nodeId, int occurrence, Object operand) {
        // Handle list operands separately (for $in/$nin/$all operators)
        if (operand instanceof List<?> list) {
            return pipelineCtx.createListOperand(nodeId, (List<BqlValue>) list);
        }

        BqlValue literalValue = toBqlValue(operand);
        return pipelineCtx.createOperand(nodeId, occurrence, literalValue);
    }

    /**
     * Converts a {@link BqlValue}, {@link Boolean} or {@link Integer} operand to a {@link BqlValue}.
     *
     * @throws IllegalArgumentException if the operand is null or has another type
     */
    private static BqlValue toBqlValue(Object operand) {
        return switch (operand) {
            case BqlValue bqlValue -> bqlValue;
            case Boolean bool -> new BooleanVal(bool);
            case Integer intVal -> new Int32Val(intVal);
            case null -> throw new IllegalArgumentException("Cannot convert null operand");
            default ->
                    throw new IllegalArgumentException("Unsupported operand type: " + operand.getClass().getSimpleName());
        };
    }
}
