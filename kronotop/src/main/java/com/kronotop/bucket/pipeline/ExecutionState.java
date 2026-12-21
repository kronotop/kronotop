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

import org.bson.types.ObjectId;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Mutable state that one pipeline node keeps across paginated executions.
 * <p>
 * Every node in the query pipeline owns one instance. It is stored inside the cursor, so it
 * survives between ADVANCE calls. The state holds where a scan left off (the scan range and the
 * last read index key), how many results the node may still produce (limit), whether the
 * underlying data source is fully consumed (exhausted flag), and which documents were already
 * returned (for deduplication across pages). Union and ordered merge nodes also save the
 * checkpoints of their children before execution, so they can rewind a child that read too many
 * entries. Ordered concat and ordered merge nodes keep the list of children that run for the
 * query, in run order.
 *
 * @see QueryContext#getOrCreateExecutionState(int)
 */
public class ExecutionState {
    private final AtomicInteger limit = new AtomicInteger();
    private volatile boolean exhausted;
    private volatile SelectorPair selector;
    private volatile byte[] resumeKey;
    private volatile Roaring64Bitmap returnedHandles;
    private volatile Set<ObjectId> returnedObjectIds;
    private volatile Map<Integer, SavedCursorCheckpoint> savedChildCheckpoints;
    private volatile List<PipelineNode> orderedChildren;
    private volatile boolean scanReversed;

    public byte[] getResumeKey() {
        return resumeKey;
    }

    public void setResumeKey(byte[] resumeKey) {
        this.resumeKey = resumeKey;
    }

    public int getLimit() {
        return limit.get();
    }

    public void setLimit(int limit) {
        this.limit.set(limit);
    }

    public boolean isExhausted() {
        return exhausted;
    }

    public void setExhausted(boolean exhausted) {
        this.exhausted = exhausted;
    }

    public SelectorPair getSelector() {
        return selector;
    }

    public void setSelector(SelectorPair selector) {
        this.selector = selector;
    }

    public Roaring64Bitmap getReturnedHandles() {
        return returnedHandles;
    }

    public void setReturnedHandles(Roaring64Bitmap returnedHandles) {
        this.returnedHandles = returnedHandles;
    }

    public Set<ObjectId> getReturnedObjectIds() {
        return returnedObjectIds;
    }

    public void setReturnedObjectIds(Set<ObjectId> returnedObjectIds) {
        this.returnedObjectIds = returnedObjectIds;
    }

    public Map<Integer, SavedCursorCheckpoint> getSavedChildCheckpoints() {
        return savedChildCheckpoints;
    }

    public void setSavedChildCheckpoints(Map<Integer, SavedCursorCheckpoint> savedChildCheckpoints) {
        this.savedChildCheckpoints = savedChildCheckpoints;
    }

    public List<PipelineNode> getOrderedChildren() {
        return orderedChildren;
    }

    public void setOrderedChildren(List<PipelineNode> orderedChildren) {
        this.orderedChildren = orderedChildren;
    }

    public boolean isScanReversed() {
        return scanReversed;
    }

    public void setScanReversed(boolean scanReversed) {
        this.scanReversed = scanReversed;
    }

    /**
     * Holds the cursor position of a child node, saved before an execution round of a union or
     * ordered merge node. The parent node restores it to move the child back to where it was
     * before the round.
     */
    public record SavedCursorCheckpoint(SelectorPair selector, byte[] resumeKey) {
    }
}
