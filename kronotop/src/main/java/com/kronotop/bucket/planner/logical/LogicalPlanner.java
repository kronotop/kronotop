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

package com.kronotop.bucket.planner.logical;

import com.kronotop.bucket.bql.ast.*;
import com.kronotop.bucket.planner.Operator;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Turns a parsed BQL query into a logical plan.
 *
 * <p>The planner works in two steps. First it converts a {@link BqlExpr} from the parser
 * into a {@link LogicalNode} tree. Then it runs a list of transforms over that tree. Every
 * transform simplifies the plan without changing what the query means. The result feeds the
 * physical planner.
 *
 * <p>The default pipeline runs these passes in order:
 * <ol>
 *   <li>{@code FlattenAndOrTransform}: merges nested AND/OR nodes.</li>
 *   <li>{@code RemoveDoubleNotTransform}: removes double negation, so NOT(NOT(x)) becomes x.</li>
 *   <li>{@code ConstantFoldingTransform}: folds TRUE and FALSE constants into the tree.</li>
 * </ol>
 *
 * <p>No pass reads the values of a query. A plan is cached by the shape of its query and runs
 * again with other values, so it must not depend on them.
 *
 * <p>A second constructor takes a custom pipeline for tests or new rules.
 */
public final class LogicalPlanner {

    private final List<LogicalTransform> pipeline;
    private final LogicalPlanValidator validator;

    /**
     * Creates a planner with the default pipeline.
     */
    public LogicalPlanner() {
        this.pipeline = List.of(
                new FlattenAndOrTransform(),
                new RemoveDoubleNotTransform(),
                new ConstantFoldingTransform()
        );
        this.validator = new LogicalPlanValidator();
    }

    /**
     * Creates a planner with a custom pipeline. Useful for tests or new rules.
     */
    public LogicalPlanner(List<LogicalTransform> customPipeline) {
        this.pipeline = List.copyOf(customPipeline);
        this.validator = new LogicalPlanValidator();
    }

    /**
     * Builds an optimized logical plan from the parsed query.
     */
    public LogicalNode plan(BqlExpr root) {
        Objects.requireNonNull(root, "root expression must not be null");

        // Convert the parser AST into a logical tree
        LogicalNode logical = convert(root);

        // Run the pipeline (each pass may rewrite the tree)
        for (LogicalTransform pass : pipeline) {
            logical = pass.transform(logical);
        }

        return logical;
    }

    /**
     * Builds an optimized logical plan from the parsed query and validates it.
     * Throws {@link LogicalPlanValidationException} if the plan is invalid.
     */
    public LogicalNode planAndValidate(BqlExpr root) {
        LogicalNode plan = plan(root);

        LogicalPlanValidator.ValidationResult result = validator.validate(plan);
        if (!result.valid()) {
            throw new LogicalPlanValidationException("Invalid logical plan", result);
        }

        return plan;
    }

    /**
     * Validates an existing logical plan.
     */
    public LogicalPlanValidator.ValidationResult validate(LogicalNode plan) {
        return validator.validate(plan);
    }

    /**
     * Checks if a logical plan is well-formed (no structural errors).
     */
    public boolean isWellFormed(LogicalNode plan) {
        return validator.isWellFormed(plan);
    }

    private LogicalNode convert(BqlExpr expr) {
        if (expr instanceof BqlAnd(List<BqlExpr> children)) {
            return new LogicalAnd(convertList(children));
        }
        if (expr instanceof BqlOr(List<BqlExpr> children)) {
            return new LogicalOr(convertList(children));
        }
        if (expr instanceof BqlNot(BqlExpr _expr)) {
            return new LogicalNot(convert(_expr));
        }
        if (expr instanceof BqlElemMatch(String selector, BqlExpr _expr, ElemMatchForm form)) {
            return new LogicalElemMatch(selector, convert(_expr), form);
        }
        // Selector comparisons -> filter
        if (expr instanceof BqlEq(String selector, BqlValue value)) return toFilter(selector, Operator.EQ, value);
        if (expr instanceof BqlNe(String selector, BqlValue value)) return toFilter(selector, Operator.NE, value);
        if (expr instanceof BqlGt(String selector, BqlValue value)) return toFilter(selector, Operator.GT, value);
        if (expr instanceof BqlGte(String selector, BqlValue value)) return toFilter(selector, Operator.GTE, value);
        if (expr instanceof BqlLt(String selector, BqlValue value)) return toFilter(selector, Operator.LT, value);
        if (expr instanceof BqlLte(String selector, BqlValue value)) return toFilter(selector, Operator.LTE, value);
        // An empty $in matches nothing and an empty $nin matches everything
        if (expr instanceof BqlIn(String selector, List<BqlValue> values))
            return values.isEmpty() ? LogicalFalse.INSTANCE : toFilter(selector, Operator.IN, values);
        if (expr instanceof BqlNin(String selector, List<BqlValue> values))
            return values.isEmpty() ? LogicalTrue.INSTANCE : toFilter(selector, Operator.NIN, values);
        if (expr instanceof BqlAll(String selector, List<BqlValue> values))
            return toFilter(selector, Operator.ALL, values);
        if (expr instanceof BqlSize(String selector, Int32Val size)) return toFilter(selector, Operator.SIZE, size);
        if (expr instanceof BqlExists(String selector, boolean exists))
            return toFilter(selector, Operator.EXISTS, exists);
        if (expr instanceof BqlRegex(String selector, RegexVal value))
            return toFilter(selector, Operator.REGEX, value);

        throw new IllegalArgumentException("Unsupported BqlExpr type: " + expr.getClass());
    }

    private List<LogicalNode> convertList(List<BqlExpr> children) {
        return children.stream().map(this::convert).collect(Collectors.toCollection(ArrayList::new));
    }

    private LogicalFilter toFilter(String selector, Operator op, Object operand) {
        return new LogicalFilter(selector, op, operand);
    }

    /**
     * A single pass that may rewrite the plan tree. Each pass keeps the query meaning the same.
     */
    public interface LogicalTransform {
        LogicalNode transform(LogicalNode root);
    }

    /**
     * Shared utility methods for transform implementations.
     */
    static final class TransformUtil {

        /**
         * Common child processing for AND nodes with constant folding.
         * Filters out TRUE children and returns FALSE immediately if any child is FALSE.
         */
        static LogicalNode processAndChildren(List<LogicalNode> children, Function<LogicalNode, LogicalNode> rewriter) {
            if (children == null || children.isEmpty()) {
                return LogicalTrue.INSTANCE;
            }

            List<LogicalNode> rewrittenChildren = new ArrayList<>();
            for (LogicalNode child : children) {
                LogicalNode rewritten = rewriter.apply(child);
                if (rewritten instanceof LogicalFalse) {
                    return LogicalFalse.INSTANCE; // AND with FALSE is FALSE
                }
                // Skip TRUE children (they don't affect AND result)
                if (!(rewritten instanceof LogicalTrue)) {
                    rewrittenChildren.add(rewritten);
                }
            }

            return simplifyAndNode(rewrittenChildren);
        }

        /**
         * Common child processing for OR nodes with constant folding.
         * Filters out FALSE children and returns TRUE immediately if any child is TRUE.
         */
        static LogicalNode processOrChildren(List<LogicalNode> children, Function<LogicalNode, LogicalNode> rewriter) {
            if (children == null || children.isEmpty()) {
                return LogicalFalse.INSTANCE;
            }

            List<LogicalNode> rewrittenChildren = new ArrayList<>();
            for (LogicalNode child : children) {
                LogicalNode rewritten = rewriter.apply(child);
                if (rewritten instanceof LogicalTrue) {
                    return LogicalTrue.INSTANCE; // OR with TRUE is TRUE
                }
                // Skip FALSE children (they don't affect OR result)
                if (!(rewritten instanceof LogicalFalse)) {
                    rewrittenChildren.add(rewritten);
                }
            }

            return simplifyOrNode(rewrittenChildren);
        }

        /**
         * Simplifies AND node based on number of children.
         */
        static LogicalNode simplifyAndNode(List<LogicalNode> children) {
            if (children.isEmpty()) {
                return LogicalTrue.INSTANCE;
            } else if (children.size() == 1) {
                return children.get(0);
            } else {
                return new LogicalAnd(children);
            }
        }

        /**
         * Simplifies OR node based on number of children.
         */
        static LogicalNode simplifyOrNode(List<LogicalNode> children) {
            if (children.isEmpty()) {
                return LogicalFalse.INSTANCE;
            } else if (children.size() == 1) {
                return children.get(0);
            } else {
                return new LogicalOr(children);
            }
        }

        /**
         * Simplifies ElemMatch node based on its sub-plan. A FALSE sub-plan makes it FALSE. A TRUE
         * sub-plan stays, because the array still needs at least one element.
         */
        static LogicalNode simplifyElemMatchNode(LogicalElemMatch elemMatch, LogicalNode subPlan) {
            if (subPlan instanceof LogicalFalse) {
                return LogicalFalse.INSTANCE;
            }
            return elemMatch.withSubPlan(subPlan);
        }
    }

    /**
     * Flattens nested AND/OR nodes, so AND(a, AND(b,c)) becomes AND(a,b,c).
     */
    private static final class FlattenAndOrTransform implements LogicalTransform {
        @Override
        public LogicalNode transform(LogicalNode root) {
            return rewrite(root);
        }

        private LogicalNode rewrite(LogicalNode n) {
            if (n instanceof LogicalAnd(List<LogicalNode> children)) {
                List<LogicalNode> flat = new ArrayList<>();
                for (LogicalNode child : children) {
                    LogicalNode r = rewrite(child);
                    if (r instanceof LogicalAnd(List<LogicalNode> _children)) flat.addAll(_children);
                    else flat.add(r);
                }
                return new LogicalAnd(flat);
            }
            if (n instanceof LogicalOr(List<LogicalNode> children)) {
                List<LogicalNode> flat = new ArrayList<>();
                for (LogicalNode child : children) {
                    LogicalNode r = rewrite(child);
                    if (r instanceof LogicalOr(List<LogicalNode> _children)) flat.addAll(_children);
                    else flat.add(r);
                }
                return new LogicalOr(flat);
            }
            if (n instanceof LogicalNot(LogicalNode child)) {
                return new LogicalNot(rewrite(child));
            }
            if (n instanceof LogicalElemMatch elemMatch) {
                return elemMatch.withSubPlan(rewrite(elemMatch.subPlan()));
            }
            return n; // Filter or untouched node
        }
    }

    /**
     * Eliminates NOT(NOT(x)) patterns.
     */
    private static final class RemoveDoubleNotTransform implements LogicalTransform {
        @Override
        public LogicalNode transform(LogicalNode root) {
            return rewrite(root);
        }

        private LogicalNode rewrite(LogicalNode n) {
            if (n instanceof LogicalNot(LogicalNode child)) {
                LogicalNode inner = rewrite(child);
                if (inner instanceof LogicalNot(LogicalNode child1)) {
                    // NOT(NOT(x)) -> x             (double negation elimination)
                    return rewrite(child1);
                }
                return new LogicalNot(inner);
            }
            // Recurse into the other node types
            if (n instanceof LogicalAnd(List<LogicalNode> children)) {
                return new LogicalAnd(children.stream().map(this::rewrite).toList());
            }
            if (n instanceof LogicalOr(List<LogicalNode> children)) {
                return new LogicalOr(children.stream().map(this::rewrite).toList());
            }
            if (n instanceof LogicalElemMatch elemMatch) {
                return elemMatch.withSubPlan(rewrite(elemMatch.subPlan()));
            }
            return n; // Filter or untouched node
        }
    }

    /**
     * Folds TRUE and FALSE constants into the tree.
     * <p>Examples:
     * <ul>
     *   <li>{@code AND(TRUE, TRUE) -> TRUE}</li>
     *   <li>{@code AND(TRUE, FALSE) -> FALSE}</li>
     *   <li>{@code OR(FALSE, FALSE) -> FALSE}</li>
     *   <li>{@code OR(TRUE, FALSE) -> TRUE}</li>
     * </ul>
     */
    private static final class ConstantFoldingTransform implements LogicalTransform {
        @Override
        public LogicalNode transform(LogicalNode root) {
            return rewrite(root);
        }

        private LogicalNode rewrite(LogicalNode n) {
            switch (n) {
                case LogicalAnd(List<LogicalNode> children) -> {
                    return TransformUtil.processAndChildren(children, this::rewrite);
                }
                case LogicalOr(List<LogicalNode> children) -> {
                    return TransformUtil.processOrChildren(children, this::rewrite);
                }
                case LogicalNot(LogicalNode child) -> {
                    LogicalNode rewrittenChild = rewrite(child);
                    if (rewrittenChild instanceof LogicalTrue) {
                        return LogicalFalse.INSTANCE; // NOT(TRUE) = FALSE
                    } else if (rewrittenChild instanceof LogicalFalse) {
                        return LogicalTrue.INSTANCE; // NOT(FALSE) = TRUE
                    } else {
                        return new LogicalNot(rewrittenChild);
                    }
                }
                case LogicalElemMatch elemMatch -> {
                    return TransformUtil.simplifyElemMatchNode(elemMatch, rewrite(elemMatch.subPlan()));
                }
                default -> {
                    return n; // Filter, TRUE, FALSE - already constants
                }
            }
        }
    }
}
