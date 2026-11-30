/*
 * Copyright (c) 2023-2026 Burak Sezer
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package com.kronotop.bucket.handlers;

import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.kronotop.Context;
import com.kronotop.bucket.BucketMetadata;
import com.kronotop.bucket.BucketMetadataUtil;
import com.kronotop.bucket.Collation;
import com.kronotop.bucket.handlers.protocol.BucketIndexMessage;
import com.kronotop.bucket.handlers.protocol.BucketIndexSubcommand;
import com.kronotop.bucket.index.*;
import com.kronotop.internal.ProtocolMessageUtil;
import com.kronotop.namespace.NamespaceUtil;
import com.kronotop.server.*;
import com.kronotop.server.resp3.*;
import io.netty.buffer.ByteBuf;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.kronotop.AsyncCommandExecutor.supplyAsync;
import static com.kronotop.server.RESPUtil.bulkString;

class BucketIndexDescribeSubcommand implements SubcommandHandler {
    private final Context context;

    BucketIndexDescribeSubcommand(Context context) {
        this.context = context;
    }

    private static MapRedisMessage getCollation(Collation collation) {
        Map<RedisMessage, RedisMessage> map = new LinkedHashMap<>();
        if (collation == null) {
            return MapRedisMessage.EMPTY_INSTANCE;
        }

        map.put(bulkString("locale"), bulkString(collation.locale()));
        map.put(bulkString("strength"), new IntegerRedisMessage(collation.strength()));
        map.put(bulkString("case_level"), booleanMessage(collation.caseLevel()));
        map.put(bulkString("case_first"), bulkString(collation.caseFirst()));
        map.put(bulkString("numeric_ordering"), booleanMessage(collation.numericOrdering()));
        map.put(bulkString("alternate"), bulkString(collation.alternate()));
        map.put(bulkString("backwards"), booleanMessage(collation.backwards()));
        map.put(bulkString("normalization"), booleanMessage(collation.normalization()));
        map.put(bulkString("max_variable"), bulkString(collation.maxVariable()));
        return new MapRedisMessage(map);
    }

    private static MapRedisMessage getStatistics(IndexStatistics statistics) {
        Map<RedisMessage, RedisMessage> stats = new LinkedHashMap<>();
        stats.put(bulkString("cardinality"), new IntegerRedisMessage(statistics.cardinality()));
        return new MapRedisMessage(stats);
    }

    private static BooleanRedisMessage booleanMessage(boolean value) {
        return value ? BooleanRedisMessage.TRUE : BooleanRedisMessage.FALSE;
    }

    private static Map<RedisMessage, RedisMessage> getSingleFieldDescription(SingleFieldIndexDefinition definition, IndexStatistics statistics) {
        Map<RedisMessage, RedisMessage> description = new LinkedHashMap<>();
        description.put(bulkString("index_type"), bulkString("single_field"));
        description.put(bulkString("id"), new IntegerRedisMessage(definition.id()));
        description.put(bulkString("selector"), bulkString(definition.selector()));
        description.put(bulkString("bson_type"), bulkString(definition.bsonType().name()));
        description.put(bulkString("direction"), bulkString(definition.sortDirection().name()));
        description.put(bulkString("nulls"), bulkString(definition.nullPosition().name()));
        description.put(bulkString("status"), bulkString(definition.status().name()));
        description.put(bulkString("unique"), booleanMessage(definition.unique()));
        description.put(bulkString("collation"), getCollation(definition.collation()));
        description.put(bulkString("statistics"), getStatistics(statistics));
        return description;
    }

    private static Map<RedisMessage, RedisMessage> getVectorDescription(VectorIndexDefinition definition, IndexStatistics statistics) {
        Map<RedisMessage, RedisMessage> description = new LinkedHashMap<>();
        description.put(bulkString("index_type"), bulkString("vector"));
        description.put(bulkString("id"), new IntegerRedisMessage(definition.id()));
        description.put(bulkString("selector"), bulkString(definition.selector()));
        description.put(bulkString("dimensions"), new IntegerRedisMessage(definition.dimensions()));
        description.put(bulkString("distance"), bulkString(definition.distance().name()));
        description.put(bulkString("status"), bulkString(definition.status().name()));
        description.put(bulkString("statistics"), getStatistics(statistics));
        return description;
    }

    private static Map<RedisMessage, RedisMessage> getCompoundDescription(CompoundIndexDefinition definition, IndexStatistics statistics) {
        Map<RedisMessage, RedisMessage> description = new LinkedHashMap<>();
        description.put(bulkString("index_type"), bulkString("compound"));
        description.put(bulkString("id"), new IntegerRedisMessage(definition.id()));

        List<RedisMessage> fieldsList = new ArrayList<>();
        for (CompoundIndexField field : definition.fields()) {
            Map<RedisMessage, RedisMessage> fieldMap = new LinkedHashMap<>();
            fieldMap.put(bulkString("selector"), bulkString(field.selector()));
            fieldMap.put(bulkString("bson_type"), bulkString(field.bsonType().name()));
            fieldMap.put(bulkString("direction"), bulkString(field.sortDirection().name()));
            fieldMap.put(bulkString("nulls"), bulkString(field.nullPosition().name()));
            fieldsList.add(new MapRedisMessage(fieldMap));
        }
        description.put(bulkString("fields"), new ArrayRedisMessage(fieldsList));

        description.put(bulkString("status"), bulkString(definition.status().name()));
        description.put(bulkString("unique"), booleanMessage(definition.unique()));
        description.put(bulkString("collation"), getCollation(definition.collation()));
        description.put(bulkString("statistics"), getStatistics(statistics));
        return description;
    }

    @Override
    public void execute(Request request, Response response) {
        DescribeArguments arguments = new DescribeArguments(request.getArguments());
        request.getSession().setBucket(arguments.bucket);
        supplyAsync(context, response, () -> {
            Session session = request.getSession();
            try (Transaction tr = context.getTransactionManager().create(session)) {
                String namespace = NamespaceUtil.resolve(session, arguments.namespace);
                BucketMetadata metadata = BucketMetadataUtil.open(context, tr, namespace, arguments.bucket);

                VectorIndex vectorIndex = metadata.vectorIndexes().getIndexByName(arguments.index, IndexSelectionPolicy.ALL);
                if (vectorIndex != null) {
                    VectorIndexDefinition definition = VectorIndexUtil.loadIndexDefinition(tr, vectorIndex.subspace());
                    IndexStatistics statistics = BucketMetadataUtil.readIndexStatistics(tr, metadata.subspace(), definition.id());
                    return getVectorDescription(definition, statistics);
                }

                CompoundIndex compoundIndex = metadata.compoundIndexes().getIndexByName(arguments.index, IndexSelectionPolicy.ALL);
                if (compoundIndex != null) {
                    CompoundIndexDefinition definition = CompoundIndexUtil.loadIndexDefinition(tr, compoundIndex.subspace());
                    IndexStatistics statistics = BucketMetadataUtil.readIndexStatistics(tr, metadata.subspace(), definition.id());
                    return getCompoundDescription(definition, statistics);
                }

                DirectorySubspace indexSubspace = IndexUtil.open(tr, metadata.subspace(), arguments.index);
                SingleFieldIndexDefinition definition = SingleFieldIndexUtil.loadIndexDefinition(tr, indexSubspace);
                IndexStatistics statistics = BucketMetadataUtil.readIndexStatistics(tr, metadata.subspace(), definition.id());
                return getSingleFieldDescription(definition, statistics);
            }
        }, response::writeMap);
    }

    private static class DescribeArguments {
        private final String bucket;
        private final String index;
        private final String namespace;

        DescribeArguments(ArrayList<ByteBuf> args) {
            if (args.size() < 3 || args.size() > 5) {
                throw new WrongNumberOfArgumentsException(BucketIndexMessage.COMMAND, BucketIndexSubcommand.DESCRIBE);
            }
            bucket = ProtocolMessageUtil.readAsString(args.get(1));
            index = ProtocolMessageUtil.readAsString(args.get(2));
            namespace = ProtocolMessageUtil.readTrailingNamespace(args, 3);
        }
    }
}
