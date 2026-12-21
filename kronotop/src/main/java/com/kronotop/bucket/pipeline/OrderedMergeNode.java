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

import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.Tuple;
import com.kronotop.bucket.index.CompoundIndexDefinition;
import com.kronotop.bucket.index.CompoundIndexKeys;
import com.kronotop.bucket.index.IndexSelectionPolicy;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.function.Consumer;

/**
 * Merges its child scans into one result in the SORTBY order.
 * <p>
 * A query uses this node when its OR branches scan the same compound index for different values
 * of one field, and SORTBY names a later index field. An $in filter gives such branches. Each
 * child returns its entries in the SORTBY order. In a round, every child reads one page, and the
 * node takes the entry that comes first among the pages until it reaches its limit. It then moves
 * each child back to the last entry it took from that child, so the next round reads the entries
 * it did not take.
 * <pre>
 * Index on (a, b), a $in [1, 2], SORTBY b ASC:
 * scan a = 1    (1, 5) (1, 9)
 * scan a = 2    (2, 3) (2, 7)
 * result        (2, 3) (1, 5) (2, 7) (1, 9)
 * </pre>
 */
public class OrderedMergeNode extends AbstractOrderedNode {
    private final CompoundIndexDefinition index;
    private final int eqFieldCount;

    /**
     * Creates a node that merges the given scans.
     *
     * @param id         the node ID
     * @param children   the scans to merge, one for each value of the value field
     * @param valueField the field whose EQ value is the only difference between the children
     */
    public OrderedMergeNode(int id, List<PipelineNode> children, String valueField) {
        super(id, children, valueField);
        CompoundIndexScanNode first = (CompoundIndexScanNode) children.getFirst();
        this.index = first.indexDefinition();
        // Every child has EQ filters on the same leading index fields
        this.eqFieldCount = first.eqSelectors().size();
    }

    // Clears the pages of the previous round and splits the limit of this node among the children
    // that are not exhausted, so a round reads about the limit in total. The merge stops when a
    // page runs out before its scan ends, so small pages keep the SORTBY order and only need more
    // rounds.
    void prepareRound(QueryContext ctx) {
        List<PipelineNode> children = children(ctx);
        int nonExhaustedChildren = 0;
        for (PipelineNode child : children) {
            if (!ctx.getOrCreateExecutionState(child.id()).isExhausted()) {
                nonExhaustedChildren++;
            }
        }
        int limit = (int) Math.ceil((double) ctx.getOrCreateExecutionState(id()).getLimit() / nonExhaustedChildren);
        for (PipelineNode child : children) {
            DocumentLocationSink page = ctx.sinks().loadDocumentLocationSink(child.id());
            if (page != null) {
                page.clear();
            }
            ctx.getOrCreateExecutionState(child.id()).setLimit(limit);
        }
    }

    @Override
    public void execute(QueryContext ctx) {
        List<Page> pages = loadPages(ctx);
        DocumentLocationSink sink = ctx.sinks().loadOrCreateDocumentLocationSink(id());
        merge(pages, ctx.getOrCreateExecutionState(id()).getLimit(), null, sink::append);
        settleCursors(ctx, pages);
    }

    // Moves the children back so that the next round starts after lastKept, the last entry that
    // stays in the result of this round.
    void rewindTo(QueryContext ctx, DocumentRef lastKept) {
        List<Page> pages = loadPages(ctx);
        merge(pages, Integer.MAX_VALUE, lastKept.indexKey(), ignored -> {
        });
        settleCursors(ctx, pages);
    }

    // Returns the pages that the children read in this round.
    private List<Page> loadPages(QueryContext ctx) {
        List<PipelineNode> children = children(ctx);
        List<Page> pages = new ArrayList<>(children.size());
        DirectorySubspace subspace = null;
        for (PipelineNode child : children) {
            DocumentLocationSink childSink = ctx.sinks().loadDocumentLocationSink(child.id());
            if (childSink == null || childSink.size() == 0) {
                continue;
            }
            if (subspace == null) {
                subspace = ctx.metadata().compoundIndexes().getIndexByName(index.name(), IndexSelectionPolicy.READ).subspace();
            }
            ExecutionState childState = ctx.getOrCreateExecutionState(child.id());
            byte[] eqPrefix = eqPrefix(subspace, childSink.entries().getFirst().indexKey());
            // A scan returns fewer entries than its limit only when its range has no more entries
            boolean rangeEnded = childSink.size() < childState.getLimit();
            pages.add(new Page(child.id(), childState, childSink.entries(), eqPrefix, rangeEnded));
        }
        return pages;
    }

    // Returns the key prefix that every entry of one child shares: the index subspace and the
    // values of the fields with an EQ filter.
    private byte[] eqPrefix(DirectorySubspace subspace, byte[] indexKey) {
        // Key layout: (ENTRIES, val1, ..., valN, ObjectId)
        Tuple key = subspace.unpack(indexKey);
        return CompoundIndexKeys.entryPrefix(subspace, key.getItems().subList(1, 1 + eqFieldCount));
    }

    // Takes entries from the pages in the SORTBY order and passes each one to the consumer. It
    // stops at the limit or after the entry with the stop key. It also stops when a page runs out
    // and its scan has more entries to read.
    private static void merge(List<Page> pages, int limit, byte[] stopKey, Consumer<DocumentLocation> consumer) {
        if (pages.isEmpty()) {
            return;
        }
        // Every child reads the index in the same direction
        Comparator<Page> byNextEntry = Page::compareNextEntry;
        if (pages.getFirst().state.isScanReversed()) {
            byNextEntry = byNextEntry.reversed();
        }
        PriorityQueue<Page> queue = new PriorityQueue<>(pages.size(), byNextEntry);
        queue.addAll(pages);

        int taken = 0;
        while (taken < limit && !queue.isEmpty()) {
            Page page = queue.poll();
            DocumentLocation entry = page.entries.get(page.taken++);
            consumer.accept(entry);
            taken++;
            if (stopKey != null && Arrays.equals(entry.indexKey(), stopKey)) {
                return;
            }
            if (page.taken < page.entries.size()) {
                queue.add(page);
            } else if (!page.rangeEnded) {
                // The scan may still have an entry that comes before the entries of the other pages
                return;
            }
        }
    }

    // Sets where each child continues in the next round: after the last entry the merge took
    // from it, or at its position before this round if the merge took none. A child is marked
    // exhausted when its range ended and the merge took all of its entries.
    private void settleCursors(QueryContext ctx, List<Page> pages) {
        ExecutionState state = ctx.getOrCreateExecutionState(id());
        CursorManager cursorManager = ctx.env().cursorManager();
        Map<Integer, ExecutionState.SavedCursorCheckpoint> checkpoints = state.getSavedChildCheckpoints();
        for (Page page : pages) {
            if (page.taken == 0) {
                cursorManager.restoreCheckpoint(page.state, checkpoints.get(page.childId));
                continue;
            }
            cursorManager.rewindCursor(ctx, page.childId, page.entries.get(page.taken - 1));
            page.state.setExhausted(page.rangeEnded && page.taken == page.entries.size());
        }

        boolean exhausted = true;
        for (PipelineNode child : children(ctx)) {
            if (!ctx.getOrCreateExecutionState(child.id()).isExhausted()) {
                exhausted = false;
                break;
            }
        }
        state.setExhausted(exhausted);
    }

    // The entries that one child read in a round, and how many of them the merge has taken.
    private static final class Page {
        private final int childId;
        private final ExecutionState state;
        private final List<DocumentLocation> entries;
        private final byte[] eqPrefix;
        private final boolean rangeEnded;
        private int taken;

        private Page(int childId, ExecutionState state, List<DocumentLocation> entries, byte[] eqPrefix, boolean rangeEnded) {
            this.childId = childId;
            this.state = state;
            this.entries = entries;
            this.eqPrefix = eqPrefix;
            this.rangeEnded = rangeEnded;
        }

        // Compares the next entries of two pages by the part of the index key after the EQ
        // prefix: the values of the other index fields, then the ObjectId. A scan returns its
        // entries in this order.
        private static int compareNextEntry(Page a, Page b) {
            byte[] keyA = a.entries.get(a.taken).indexKey();
            byte[] keyB = b.entries.get(b.taken).indexKey();
            return Arrays.compareUnsigned(keyA, a.eqPrefix.length, keyA.length, keyB, b.eqPrefix.length, keyB.length);
        }
    }
}
