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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * Runs a query pipeline and returns the matching documents.
 *
 * <p>Reads from two sink types: {@link PersistedEntrySink} holds documents already in memory,
 * {@link DocumentLocationSink} holds locations that are read from storage.
 */
public final class ReadExecutor extends BaseExecutor implements Executor<List<ByteBuffer>> {
    private final PipelineExecutor executor;

    public ReadExecutor(PipelineExecutor executor) {
        this.executor = executor;
    }

    /**
     * Executes the read operation by processing the pipeline and retrieving identified documents.
     *
     * @param tr  the FoundationDB transaction to use for read operations
     * @param ctx the query context containing the pipeline plan and execution environment
     * @return a list of document content (ByteBuffer) for all retrieved documents
     * @throws RuntimeException if document retrieval operations fail
     */
    @Override
    public List<ByteBuffer> execute(Transaction tr, QueryContext ctx) {
        executor.execute(tr, ctx);

        PipelineNode head = findHeadNode(ctx.plan());

        if (head == null) {
            return List.of();
        }

        DataSink sink = ctx.sinks().load(head.id());
        if (sink == null) {
            return List.of();
        }
        List<ByteBuffer> result = new ArrayList<>();
        try {
            return switch (sink) {
                case PersistedEntrySink persistedEntrySink -> {
                    for (PersistedEntry entry : persistedEntrySink.entries()) {
                        result.add(entry.document());
                    }
                    yield applyLimit(ctx, result);
                }
                case DocumentLocationSink documentLocationSink -> {
                    // Deduplicate by ObjectId only when a multi-key index produced the results
                    if (ctx.isScannedIndexMultiKey()) {
                        documentLocationSink.dedupByObjectId();
                    }

                    if (documentLocationSink.size() == 0) {
                        yield result;
                    }

                    // Batch retrieve all documents
                    List<ByteBuffer> documents = ctx.env().documentRetriever().retrieveDocuments(documentLocationSink.entries());

                    result.addAll(documents);

                    yield applyLimit(ctx, result);
                }
            };
        } finally {
            sink.clear();
        }
    }

    private List<ByteBuffer> applyLimit(QueryContext ctx, List<ByteBuffer> result) {
        int batch = ctx.effectiveBatch();
        if (result.size() > batch) {
            return result.subList(0, batch);
        }
        return result;
    }
}
