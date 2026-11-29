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

package com.kronotop.bucket.index;

import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.foundationdb.tuple.Versionstamp;
import com.kronotop.bucket.BucketMetadataMagic;
import org.bson.types.ObjectId;

/**
 * Builds and parses the FoundationDB keys of a vector index.
 */
public final class VectorIndexKeys {

    private VectorIndexKeys() {
    }

    /**
     * Returns the entry key of a document.
     *
     * @param subspace the vector index's directory subspace
     * @param objectId the document's ObjectId as bytes
     * @return the packed {@code (ENTRIES, objectId)} key
     */
    public static byte[] entryKey(DirectorySubspace subspace, byte[] objectId) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.ENTRIES.getValue(), objectId));
    }

    /**
     * Returns the key that holds the vector index definition.
     *
     * @param subspace the vector index's directory subspace
     * @return the packed {@code (VECTOR_INDEX_DEFINITION)} key
     */
    public static byte[] definitionKey(DirectorySubspace subspace) {
        return subspace.pack(BucketMetadataMagic.VECTOR_INDEX_DEFINITION.getValue());
    }

    /**
     * Returns the key that marks an ordinal of an on-disk graph as deleted.
     *
     * @param subspace the vector index's directory subspace
     * @param baseName the base name of the on-disk graph
     * @param ordinal  the deleted ordinal
     * @return the packed {@code (GRAPH_DELETED_ORDINALS, baseName, ordinal)} key
     */
    public static byte[] deletedOrdinalKey(DirectorySubspace subspace, String baseName, int ordinal) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.GRAPH_DELETED_ORDINALS.getValue(), baseName, ordinal));
    }

    /**
     * Returns the prefix shared by all deleted ordinals of an on-disk graph.
     *
     * @param subspace the vector index's directory subspace
     * @param baseName the base name of the on-disk graph
     * @return the packed {@code (GRAPH_DELETED_ORDINALS, baseName)} prefix
     */
    public static byte[] deletedOrdinalsPrefix(DirectorySubspace subspace, String baseName) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.GRAPH_DELETED_ORDINALS.getValue(), baseName));
    }

    /**
     * Returns the ordinal stored in a deleted ordinal key.
     *
     * @param subspace the vector index's directory subspace
     * @param key      a packed {@code (GRAPH_DELETED_ORDINALS, baseName, ordinal)} key
     * @return the ordinal
     */
    public static int deletedOrdinal(DirectorySubspace subspace, byte[] key) {
        return (int) subspace.unpack(key).getLong(2);
    }

    /**
     * Returns the key that marks a graph as flushed to the local disk.
     *
     * @param subspace the vector index's directory subspace
     * @param graphId  the graph id
     * @return the packed {@code (GRAPH_FLUSHED, graphId)} key
     */
    public static byte[] graphFlushedKey(DirectorySubspace subspace, ObjectId graphId) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.GRAPH_FLUSHED.getValue(), graphId.toByteArray()));
    }

    /**
     * Returns the prefix shared by the keys of all flushed graphs.
     *
     * @param subspace the vector index's directory subspace
     * @return the packed {@code (GRAPH_FLUSHED)} prefix
     */
    public static byte[] graphsFlushedPrefix(DirectorySubspace subspace) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.GRAPH_FLUSHED.getValue()));
    }

    /**
     * Returns the key that marks a flushed graph as written to Volume.
     *
     * @param subspace the vector index's directory subspace
     * @param graphId  the graph id
     * @return the packed {@code (GRAPH_SYNCED, graphId)} key
     */
    public static byte[] graphSyncedKey(DirectorySubspace subspace, ObjectId graphId) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.GRAPH_SYNCED.getValue(), graphId.toByteArray()));
    }

    /**
     * Returns the prefix shared by the keys of all synced graphs.
     *
     * @param subspace the vector index's directory subspace
     * @return the packed {@code (GRAPH_SYNCED)} prefix
     */
    public static byte[] graphsSyncedPrefix(DirectorySubspace subspace) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.GRAPH_SYNCED.getValue()));
    }

    /**
     * Returns the graph id stored in a flushed or synced graph key.
     *
     * @param subspace the vector index's directory subspace
     * @param key      a packed {@code (GRAPH_FLUSHED, graphId)} or {@code (GRAPH_SYNCED, graphId)} key
     * @return the graph id
     */
    public static ObjectId graphId(DirectorySubspace subspace, byte[] key) {
        return new ObjectId(subspace.unpack(key).getBytes(1));
    }

    /**
     * Returns the key that binds the Volume prefix of a flushed graph.
     *
     * @param subspace the vector index's directory subspace
     * @param graphId  the graph id
     * @return the packed {@code (GRAPH_PREFIX_BINDING_KEY, graphId)} key
     */
    public static byte[] graphPrefixBindingKey(DirectorySubspace subspace, ObjectId graphId) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.GRAPH_PREFIX_BINDING_KEY.getValue(), graphId.toByteArray()));
    }

    /**
     * Returns a mutation log key with an incomplete versionstamp, to be written with
     * {@code SET_VERSIONSTAMPED_KEY}.
     *
     * @param subspace     the vector index's directory subspace
     * @param generationId the generation id of the on-heap graph
     * @param userVersion  the user version of the versionstamp
     * @return the packed {@code (VECTOR_MUTATION_LOG, generationId, versionstamp)} key
     */
    public static byte[] mutationLogKey(DirectorySubspace subspace, byte[] generationId, int userVersion) {
        Tuple tuple = Tuple.from(
                IndexSubspaceMagic.VECTOR_MUTATION_LOG.getValue(),
                generationId,
                Versionstamp.incomplete(userVersion)
        );
        return subspace.packWithVersionstamp(tuple);
    }

    /**
     * Returns the prefix shared by all mutation log entries of a generation.
     *
     * @param subspace     the vector index's directory subspace
     * @param generationId the generation id of the on-heap graph
     * @return the packed {@code (VECTOR_MUTATION_LOG, generationId)} prefix
     */
    public static byte[] mutationLogPrefix(DirectorySubspace subspace, byte[] generationId) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.VECTOR_MUTATION_LOG.getValue(), generationId));
    }

    /**
     * Returns the prefix shared by the mutation log entries of all generations.
     *
     * @param subspace the vector index's directory subspace
     * @return the packed {@code (VECTOR_MUTATION_LOG)} prefix
     */
    public static byte[] mutationLogsPrefix(DirectorySubspace subspace) {
        return subspace.pack(Tuple.from(IndexSubspaceMagic.VECTOR_MUTATION_LOG.getValue()));
    }

    /**
     * Returns the generation id and the versionstamp stored in a mutation log key.
     *
     * @param subspace the vector index's directory subspace
     * @param key      a packed {@code (VECTOR_MUTATION_LOG, generationId, versionstamp)} key
     * @return the parsed key
     */
    public static MutationLogKey parseMutationLogKey(DirectorySubspace subspace, byte[] key) {
        Tuple tuple = subspace.unpack(key);
        return new MutationLogKey(tuple.getBytes(1), tuple.getVersionstamp(2));
    }

    /**
     * Holds the parts of a mutation log key.
     *
     * @param generationId the generation id of the on-heap graph
     * @param versionstamp the versionstamp that orders the mutation
     */
    public record MutationLogKey(byte[] generationId, Versionstamp versionstamp) {
    }
}
