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
import com.kronotop.bucket.*;
import com.kronotop.bucket.bql.BqlParser;
import com.kronotop.bucket.bql.QueryShape;
import com.kronotop.bucket.bql.ast.BqlExpr;
import com.kronotop.bucket.handlers.protocol.BucketExplainMessage;
import com.kronotop.bucket.pipeline.PipelineNode;
import com.kronotop.bucket.pipeline.QueryContext;
import com.kronotop.server.Handler;
import com.kronotop.server.MessageTypes;
import com.kronotop.server.Request;
import com.kronotop.server.Response;
import com.kronotop.server.annotation.Command;
import com.kronotop.server.annotation.MinimumArgumentCount;
import com.kronotop.server.resp3.BooleanRedisMessage;
import com.kronotop.server.resp3.IntegerRedisMessage;
import com.kronotop.server.resp3.RedisMessage;

import java.util.LinkedHashMap;
import java.util.Map;

import static com.kronotop.AsyncCommandExecutor.supplyAsync;

@Command(BucketExplainMessage.COMMAND)
@MinimumArgumentCount(BucketExplainMessage.MINIMUM_ARGUMENT_COUNT)
public class BucketExplainHandler extends AbstractBucketHandler implements Handler {
    private static final int PLANNER_VERSION = 1;

    public BucketExplainHandler(BucketService service) {
        super(service);
    }

    @Override
    public void beforeExecute(Request request) {
        request.attr(MessageTypes.BUCKETEXPLAIN).set(new BucketExplainMessage(request));
    }

    private BucketMetadata openBucketMetadata(Request request, BucketExplainMessage message) {
        try (Transaction tr = context.getTransactionManager().create(request.getSession())) {
            return BucketMetadataUtil.open(context, tr, request.getSession(), message.getBucket(), message.getArguments());
        }
    }

    @Override
    public void execute(Request request, Response response) throws Exception {
        supplyAsync(context, response, () -> {
            BucketExplainMessage message = request.attr(MessageTypes.BUCKETEXPLAIN).get();

            BucketMetadata metadata = openBucketMetadata(request, message);
            BqlExpr bqlExpr = BqlParser.parse(message.getQuery());
            Collation queryCollation = message.getArguments().getCollation();
            long shapeHash = QueryShape.compute(bqlExpr, message.getArguments().getSortBy(), queryCollation);
            PlanCache.CachedPlan cachedPlan = service.getPlanCache().get(metadata.namespace(), metadata.uuid(), shapeHash);
            if (cachedPlan != null) {
                return new ExplainInput(cachedPlan.plan(), true, queryCollation);
            }

            QueryContext ctx = buildQueryContext(request, metadata, message.getQuery(), message.getArguments(), true);
            return new ExplainInput(ctx.plan(), false, queryCollation);
        }, (input) -> {
            Map<RedisMessage, RedisMessage> result = new LinkedHashMap<>();
            result.put(bulkString("is_cached"), input.isCached() ? BooleanRedisMessage.TRUE : BooleanRedisMessage.FALSE);
            if (input.queryCollation() != null) {
                result.put(bulkString("query_collation"), PipelineExplainer.explainCollation(input.queryCollation()));
            }
            result.put(bulkString("planner_version"), new IntegerRedisMessage(PLANNER_VERSION));
            result.put(bulkString("plan"), PipelineExplainer.explainAsMapMessage(input.plan()));
            response.writeMap(result);
        });
    }

    record ExplainInput(PipelineNode plan, boolean isCached, Collation queryCollation) {
    }
}