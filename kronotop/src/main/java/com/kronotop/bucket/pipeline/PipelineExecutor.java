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

import com.apple.foundationdb.Transaction;
import com.kronotop.KronotopException;
import com.kronotop.transaction.InstrumentedTransaction;

import java.time.Duration;
import java.util.*;

/*
CASE: Endurance's rotation is 67, 68 RPM.
Cooper: CASE, get ready to match our spin with the retro thrusters.
CASE: It's not possible.
Cooper: No. It's necessary.
 */

/**
 * Executes a pipeline plan by walking its node tree.
 * <p>
 * The FDB getRange limit is separate from the user-facing BATCH. It starts at the batch size and
 * grows when residual filtering returns few results, within a per-transaction time budget
 * (see {@link ScanBudget}). This cuts round trips for low-selectivity queries, and the budget
 * stops runaway scans.
 */
public class PipelineExecutor {
    private static final long TX_TIME_BUDGET_NANOS = Duration.ofSeconds(4).toNanos();

    private final PipelineEnv env;

    public PipelineExecutor(PipelineEnv env) {
        this.env = env;
    }

    /**
     * Recursively executes a pipeline node and its chain.
     * <p>
     * It calls the execute or transform method of the node, then follows the {@code next}
     * pointer to continue the chain. For a logical node, it first executes the children that
     * are not exhausted, also recursively.
     *
     * @param tr   the FoundationDB transaction for data access
     * @param ctx  the query context tracking execution state
     * @param node the pipeline node to execute
     * @throws IllegalStateException if an unknown node type is encountered
     */
    private void executePipelineNode(Transaction tr, QueryContext ctx, PipelineNode node) {
        switch (node) {
            case ScanNode scanNode -> scanNode.execute(ctx, tr);
            case LogicalNode logicalNode -> {
                // UnionNode and OrderedMergeNode rewind their children to the checkpoints saved here
                if (logicalNode instanceof UnionNode || logicalNode instanceof OrderedMergeNode) {
                    saveChildCheckpoints(ctx, logicalNode);
                }

                if (logicalNode instanceof OrderedConcatNode concat) {
                    for (PipelineNode child : concat.getOrderedChildren(ctx)) {
                        ExecutionState state = ctx.getOrCreateExecutionState(child.id());
                        if (!state.isExhausted()) {
                            executePipelineNode(tr, ctx, child);
                            break;
                        }
                    }
                } else {
                    for (PipelineNode child : logicalNode.children()) {
                        ExecutionState state = ctx.getOrCreateExecutionState(child.id());
                        if (state.isExhausted()) {
                            continue;
                        }
                        executePipelineNode(tr, ctx, child);
                    }
                }
                logicalNode.execute(ctx);
            }
            case TransformationNode transformationNode -> transformationNode.transform(ctx);
            default -> throw new IllegalStateException("Unexpected PipelineNode: " + node);
        }

        PipelineNode next = node.next();
        if (next != null) {
            ctx.setRelation(next.id(), node.id());
            executePipelineNode(tr, ctx, next);
        }
    }

    /**
     * Runs the adaptive budgeting loop that the scan and union visitors share.
     * <p>
     * The loop executes the node in growing batches until the results fill the batch size,
     * the data source is exhausted, or the time budget runs out. Two optional hooks change
     * the behavior for each node type. {@code beforeExecute} runs in each iteration before
     * execution, for example to distribute limits to union children. {@code onLimitReached}
     * runs when the results reach or exceed the batch size, for example to trim excess
     * entries and rewind cursors.
     *
     * @param tr             the FoundationDB transaction
     * @param ctx            the query context
     * @param node           the pipeline node to execute
     * @param beforeExecute  optional hook invoked each iteration before execution
     * @param onLimitReached optional hook invoked when results reach the batch size
     */
    private void executeWithAdaptiveBudget(
            Transaction tr, QueryContext ctx, PipelineNode node,
            Runnable beforeExecute, OnLimitReached onLimitReached) {
        ExecutionState state = ctx.getOrCreateExecutionState(node.id());
        int batchSize = ctx.effectiveBatch();
        ScanBudget budget = tr == null
                ? ScanBudget.unbounded(batchSize)
                : new ScanBudget(batchSize, getTransactionDeadline(tr));
        int sinkNodeId = getLastNodeId(node);

        do {
            state.setLimit(Math.max(1, budget.current()));
            if (beforeExecute != null) {
                beforeExecute.run();
            }

            int sinkSizeBefore = getSinkSize(ctx, sinkNodeId);

            executePipelineNode(tr, ctx, node);

            DataSink sink = ctx.sinks().load(sinkNodeId);
            int sinkSizeAfter = sink != null ? sink.size() : 0;

            budget.recordScanned(state.isExhausted()
                    ? (sinkSizeAfter - sinkSizeBefore)
                    : budget.current());

            if (sink == null || sinkSizeAfter == 0) {
                if (state.isExhausted() || budget.anyBudgetExhausted()) {
                    break;
                }
                budget.grow();
                continue;
            }

            if (sinkSizeAfter >= batchSize) {
                if (onLimitReached != null) {
                    onLimitReached.apply(sink, batchSize);
                }
                break;
            }

            if (state.isExhausted() || budget.anyBudgetExhausted()) {
                break;
            }
            budget.grow();
        } while (true);
    }

    private void trimAndRewindCursor(QueryContext ctx, ScanNode scanNode, DataSink sink, int limit) {
        DocumentRef lastKept = trim(sink, limit);
        ctx.env().cursorManager().rewindCursor(ctx, scanNode.id(), lastKept);
    }

    // Trims the sink to limit entries and returns the last entry it keeps.
    private DocumentRef trim(DataSink sink, int limit) {
        DocumentRef lastKept = sink.entries().get(limit - 1);
        sink.trimTo(limit);
        return lastKept;
    }

    private int getLastNodeId(PipelineNode node) {
        PipelineNode current = node;
        while (current.next() != null) {
            current = current.next();
        }
        return current.id();
    }

    private long getTransactionDeadline(Transaction tr) {
        if (tr == null) {
            return 0;
        }
        if (tr instanceof InstrumentedTransaction itx) {
            return itx.getMetrics().getStartNanos() + TX_TIME_BUDGET_NANOS;
        }
        throw new IllegalArgumentException("Transaction must be an InstrumentedTransaction");
    }

    private int getSinkSize(QueryContext ctx, int nodeId) {
        DataSink sink = ctx.sinks().load(nodeId);
        return sink != null ? sink.size() : 0;
    }

    /**
     * Distributes the parent's remaining limit evenly across non-exhausted union children.
     * Any remainder from the integer division is assigned to the first child.
     *
     * @param ctx         the query context
     * @param parentState the union node's execution state containing the remaining limit
     * @param node        the union node whose children need limit assignment
     */
    private void setChildrenLimits(QueryContext ctx, ExecutionState parentState, UnionNode node) {
        List<PipelineNode> childrenStillHasData = new ArrayList<>();
        for (PipelineNode child : node.children()) {
            ExecutionState childState = ctx.getOrCreateExecutionState(child.id());
            if (!childState.isExhausted()) {
                childrenStillHasData.add(child);
            }
        }

        if (childrenStillHasData.isEmpty()) {
            return;
        }

        int limit = parentState.getLimit();
        int childCount = childrenStillHasData.size();
        int remainder = limit % childCount;

        // Ensure childLimit is at least 1 to avoid FDB's "limit=0 means unlimited" behavior
        int childLimit = Math.max(1, (limit - remainder) / childCount);

        for (int index = 0; index < childCount; index++) {
            PipelineNode child = childrenStillHasData.get(index);
            ExecutionState childState = ctx.getOrCreateExecutionState(child.id());
            if (index == 0) {
                childState.setLimit(childLimit + remainder);
            } else {
                childState.setLimit(childLimit);
            }
        }
    }

    private void saveChildCheckpoints(QueryContext ctx, LogicalNode node) {
        ExecutionState state = ctx.getOrCreateExecutionState(node.id());
        Map<Integer, ExecutionState.SavedCursorCheckpoint> checkpoints = new HashMap<>();

        for (PipelineNode child : node.children()) {
            ExecutionState childState = ctx.getOrCreateExecutionState(child.id());
            checkpoints.put(child.id(), new ExecutionState.SavedCursorCheckpoint(
                    childState.getSelector(),
                    childState.getResumeKey()
            ));
        }
        state.setSavedChildCheckpoints(checkpoints);
    }

    private void visitScanNode(Transaction tr, QueryContext ctx, ScanNode scanNode) {
        executeWithAdaptiveBudget(tr, ctx, scanNode, null,
                (sink, limit) -> {
                    if (sink.size() > limit) {
                        trimAndRewindCursor(ctx, scanNode, sink, limit);
                    }
                });
    }

    private void visitOrderedConcatNode(Transaction tr, QueryContext ctx, OrderedConcatNode node) {
        ExecutionState state = ctx.getOrCreateExecutionState(node.id());
        int[] activeChildId = {-1};

        executeWithAdaptiveBudget(tr, ctx, node,
                () -> {
                    ScanNode active = findActiveScanChild(ctx, node);
                    if (active != null) {
                        activeChildId[0] = active.id();
                        ExecutionState childState = ctx.getOrCreateExecutionState(active.id());
                        childState.setLimit(state.getLimit());
                    }
                },
                (sink, limit) -> {
                    if (sink.size() > limit && activeChildId[0] >= 0) {
                        ScanNode activeChild = (ScanNode) findChildById(node, activeChildId[0]);
                        if (activeChild != null) {
                            trimAndRewindCursor(ctx, activeChild, sink, limit);
                        }
                    }
                });
    }

    private ScanNode findActiveScanChild(QueryContext ctx, OrderedConcatNode node) {
        for (PipelineNode child : node.getOrderedChildren(ctx)) {
            ExecutionState childState = ctx.getOrCreateExecutionState(child.id());
            if (!childState.isExhausted() && child instanceof ScanNode scanNode) {
                return scanNode;
            }
        }
        return null;
    }

    private PipelineNode findChildById(OrderedConcatNode node, int id) {
        for (PipelineNode child : node.children()) {
            if (child.id() == id) {
                return child;
            }
        }
        return null;
    }

    private void visitOrderedMergeNode(Transaction tr, QueryContext ctx, OrderedMergeNode node) {
        executeWithAdaptiveBudget(tr, ctx, node,
                () -> node.prepareRound(ctx),
                (sink, limit) -> {
                    if (sink.size() > limit) {
                        node.rewindTo(ctx, trim(sink, limit));
                    }
                });
    }

    private void visitUnionNode(Transaction tr, QueryContext ctx, UnionNode node) {
        ExecutionState state = ctx.getOrCreateExecutionState(node.id());
        executeWithAdaptiveBudget(tr, ctx, node,
                () -> setChildrenLimits(ctx, state, node), null);
    }

    /**
     * Executes the query plan of the given context. The type of the root node selects the
     * visitor. A null plan, which comes from PhysicalFalse, produces no results.
     *
     * @param tr  the FoundationDB transaction for all data access
     * @param ctx the query context containing the plan and execution options
     * @throws KronotopException if the root node type is not supported
     */
    public void execute(Transaction tr, QueryContext ctx) {
        if (Objects.isNull(ctx.plan())) {
            // PhysicalFalse -> this query makes no sense
            return;
        }

        ctx.setEnvironment(env);
        switch (ctx.plan()) {
            case ScanNode node -> visitScanNode(tr, ctx, node);
            case UnionNode node -> visitUnionNode(tr, ctx, node);
            case OrderedConcatNode node -> visitOrderedConcatNode(tr, ctx, node);
            case OrderedMergeNode node -> visitOrderedMergeNode(tr, ctx, node);
            default -> throw new KronotopException("Unknown PipelineNode type");
        }
    }

    @FunctionalInterface
    private interface OnLimitReached {
        void apply(DataSink sink, int limit);
    }
}
