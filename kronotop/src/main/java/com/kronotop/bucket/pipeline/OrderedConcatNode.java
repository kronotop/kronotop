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

import java.util.List;

/**
 * Runs its child scans one after the other. A child finishes before the next one starts.
 * <p>
 * A query uses this node when its OR branches scan the same index for different values of one
 * field, such as the branches of an $in filter. The index is a single-field index or a compound
 * index. The children run from the smallest value to the largest, so the documents come out in
 * the SORTBY order and the engine does not scan the whole index. If SORTBY names that field with
 * DESC, the children run from the largest value to the smallest.
 * <pre>
 * Index on age, age $in [30, 10], SORTBY age ASC:
 * scan age = 10, then scan age = 30
 * </pre>
 */
public class OrderedConcatNode extends AbstractOrderedNode {
    /**
     * Creates a node that runs the given scans one after the other.
     *
     * @param id         the node ID
     * @param children   the scans to run, one for each value of the value field
     * @param valueField the field whose EQ value is the only difference between the children
     */
    public OrderedConcatNode(int id, List<PipelineNode> children, String valueField) {
        super(id, children, valueField);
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
            for (PipelineNode child : children(ctx)) {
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
        for (PipelineNode child : children(ctx)) {
            if (!ctx.getOrCreateExecutionState(child.id()).isExhausted()) {
                return child;
            }
        }
        return null;
    }
}
