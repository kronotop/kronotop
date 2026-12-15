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

import com.apple.foundationdb.KeySelector;

/**
 * Saves and restores the position of a scan between paginated requests. The position is the last
 * index key that the scan read, so it works the same way for every index type.
 */
public class CursorManager {

    /**
     * Returns the selectors for the next page of a scan.
     *
     * @param state the execution state with the scan range, the scan direction and the last read key
     * @return the scan range, cut at the last read key so that the scan continues after it
     */
    SelectorPair selectors(ExecutionState state) {
        SelectorPair range = state.getSelector();
        byte[] resumeKey = state.getResumeKey();
        if (resumeKey == null) {
            return range;
        }
        if (state.isScanReversed()) {
            return new SelectorPair(range.begin(), KeySelector.firstGreaterOrEqual(resumeKey));
        }
        return new SelectorPair(KeySelector.firstGreaterThan(resumeKey), range.end());
    }

    /**
     * Saves the last index key that the scan read.
     *
     * @param state   the execution state of the scan node
     * @param lastKey the last read index key
     */
    void savePosition(ExecutionState state, byte[] lastKey) {
        state.setResumeKey(lastKey);
    }

    /**
     * Moves the scan position back to the given entry after the scan read more entries than it kept.
     *
     * @param ctx           the query context
     * @param nodeId        the id of the scan node
     * @param lastKeptEntry the last entry that stays in the result; an entry without an index key
     *                      leaves the position unchanged
     */
    void rewindCursor(QueryContext ctx, int nodeId, DocumentRef lastKeptEntry) {
        byte[] indexKey = lastKeptEntry.indexKey();
        if (indexKey != null) {
            savePosition(ctx.getOrCreateExecutionState(nodeId), indexKey);
        }
    }

    void restoreCheckpoint(ExecutionState state, ExecutionState.SavedCursorCheckpoint checkpoint) {
        state.setSelector(checkpoint.selector());
        state.setResumeKey(checkpoint.resumeKey());
        state.setExhausted(false);
    }
}
