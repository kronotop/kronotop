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
import com.apple.foundationdb.tuple.Versionstamp;
import com.kronotop.bucket.index.PrimaryIndexMaintainer;
import com.kronotop.bucket.index.SingleFieldIndex;
import com.kronotop.cluster.Route;
import com.kronotop.volume.VolumeSession;

import java.util.*;

public class BaseExecutor {

    Versionstamp resolveVolumePointer(Transaction tr, QueryContext ctx, VolumeSession session, SingleFieldIndex primaryIndex, DocumentRef docRef) {
        Integer uncommittedUserVersion = session.getUncommittedEntry(docRef.entryMetadata());
        if (uncommittedUserVersion != null) {
            // The document was inserted in this transaction, so its volume pointer cannot be read before the commit.
            return Versionstamp.incomplete(uncommittedUserVersion);
        }
        return PrimaryIndexMaintainer.getVolumePointer(tr, primaryIndex, docRef.objectId().toByteArray(), ctx.metadata());
    }

    boolean isPrimary(QueryContext ctx, int shardId) {
        Route route = ctx.env().bucketService().findRoute(shardId);
        return route != null && route.primary().equals(ctx.env().bucketService().getContext().getMember());
    }

    PipelineNode findHeadNode(PipelineNode node) {
        if (Objects.isNull(node)) {
            return null;
        }

        PipelineNode head = node;
        while (head.next() != null) {
            head = head.next();
        }
        return head;
    }

    Map<Integer, List<DocumentRef>> accumulateDocumentRefsByShardId(QueryContext ctx, DataSink sink) {
        // Deduplicate by ObjectId only when a multi-key index produced the results
        if (ctx.isScannedIndexMultiKey()) {
            sink.dedupByObjectId();
        }

        Map<Integer, List<DocumentRef>> byShardId = new HashMap<>();
        for (DocumentRef ref : sink.entries()) {
            byShardId.compute(ref.shardId(), (k, refs) -> {
                if (refs == null) {
                    refs = new ArrayList<>();
                }
                refs.add(ref);
                return refs;
            });
        }
        return byShardId;
    }
}
