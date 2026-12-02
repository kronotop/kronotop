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

package com.kronotop.bucket;

import com.kronotop.Context;
import com.kronotop.bucket.bql.QueryShape;
import com.kronotop.bucket.bql.ast.BqlExpr;
import com.kronotop.bucket.bql.ast.BqlValue;
import com.kronotop.bucket.optimizer.Optimizer;
import com.kronotop.bucket.pipeline.FullScanNode;
import com.kronotop.bucket.pipeline.PhysicalPlanParameterBinder;
import com.kronotop.bucket.pipeline.PhysicalPlanParameterBinder.ParamBinding;
import com.kronotop.bucket.pipeline.PipelineContext;
import com.kronotop.bucket.pipeline.PipelineNode;
import com.kronotop.bucket.pipeline.PipelineRewriter;
import com.kronotop.bucket.pipeline.SortOrderValidator;
import com.kronotop.bucket.planner.logical.LogicalNode;
import com.kronotop.bucket.planner.logical.LogicalPlanner;
import com.kronotop.bucket.planner.physical.PhysicalNode;
import com.kronotop.bucket.planner.physical.PhysicalPlanner;
import com.kronotop.bucket.planner.physical.PlannerContext;

import java.util.List;
import java.util.Map;

/**
 * Orchestrates the query planning pipeline for BQL queries with optional plan caching.
 *
 * <p>Transforms a parsed BQL expression into an executable pipeline through these stages:</p>
 * <ol>
 *   <li>Logical planning: AST -> logical plan ({@link LogicalPlanner})</li>
 *   <li>Physical planning: logical plan -> physical plan ({@link PhysicalPlanner})</li>
 *   <li>Optimization: rule-based rewrites of the physical plan ({@link Optimizer})</li>
 *   <li>Parameter binding: maps physical nodes to parameter indices ({@link PhysicalPlanParameterBinder})</li>
 *   <li>Pipeline rewriting: physical plan -> an executable pipeline ({@link PipelineRewriter})</li>
 * </ol>
 *
 * <p>Queries with the same {@link QueryShape} (operators, fields, value types, sort fields and
 * collation) share a cached plan in {@link PlanCache}. The plan holds parameter slots, and their
 * values come from the query context at execution time.</p>
 */
public class Planner {
    private final LogicalPlanner logicalPlanner = new LogicalPlanner();
    private final PhysicalPlanner physicalPlanner = new PhysicalPlanner();
    private final Optimizer optimizer = new Optimizer();
    private final PlanCache planCache;
    private final BucketMetrics metrics;
    private final CollatorCache collatorCache;

    /**
     * Creates a new Planner with the specified plan cache.
     *
     * @param planCache     the cache for storing and retrieving compiled plans
     * @param metrics       the counters for plan cache hits and misses
     * @param collatorCache the collator cache that builds collation keys during planning
     */
    public Planner(PlanCache planCache, BucketMetrics metrics, CollatorCache collatorCache) {
        this.planCache = planCache;
        this.metrics = metrics;
        this.collatorCache = collatorCache;
    }

    /**
     * Plans a BQL expression into an executable pipeline with optional caching.
     *
     * @param context      the context providing the current time for TTL checks
     * @param metadata     the bucket metadata containing index definitions
     * @param bqlExpr      the parsed BQL expression (AST)
     * @param parameters   the extracted parameter values for binding to the plan
     * @param usePlanCache if true, attempts to retrieve a cached plan or caches the newly created plan
     * @param maxTTL       maximum time-to-live in milliseconds for cached plans
     * @return the executable pipeline node
     */
    public PipelineNode plan(
            Context context,
            BucketMetadata metadata,
            BqlExpr bqlExpr,
            List<BqlValue> parameters,
            boolean usePlanCache,
            long maxTTL
    ) {
        return plan(context, metadata, bqlExpr, parameters, usePlanCache, maxTTL, List.of());
    }

    public PipelineNode plan(
            Context context,
            BucketMetadata metadata,
            BqlExpr bqlExpr,
            List<BqlValue> parameters,
            boolean usePlanCache,
            long maxTTL,
            List<SortField> sortBy
    ) {
        return plan(context, metadata, bqlExpr, parameters, usePlanCache, maxTTL, sortBy, null);
    }

    /**
     * Plans a BQL expression into an executable pipeline with SORTBY-aware index selection and per-query collation.
     *
     * @param context      the context providing the current time for TTL checks
     * @param metadata     the bucket metadata containing index definitions
     * @param bqlExpr      the parsed BQL expression (AST)
     * @param parameters   the extracted parameter values for binding to the plan
     * @param usePlanCache if true, attempts to retrieve a cached plan or caches the newly created plan
     * @param maxTTL       maximum time-to-live in milliseconds for cached plans
     * @param sortBy       the SORTBY fields that the planner uses to prefer matching indexes, may be empty
     * @param collation    the per-query collation override (may be null)
     * @return the executable pipeline node
     */
    public PipelineNode plan(
            Context context,
            BucketMetadata metadata,
            BqlExpr bqlExpr,
            List<BqlValue> parameters,
            boolean usePlanCache,
            long maxTTL,
            List<SortField> sortBy,
            Collation collation
    ) {
        long shapeHash = QueryShape.compute(bqlExpr, sortBy, collation);
        PlanCache.CachedPlan cachedPlan = lookup(context, metadata, shapeHash, usePlanCache, maxTTL);
        if (cachedPlan != null) {
            return cachedPlan.plan();
        }

        PlannerContext ctx = new PlannerContext(metadata);
        ctx.setCollatorCache(collatorCache);
        ctx.setSortBy(sortBy);
        if (collation != null) {
            ctx.setCollation(collation);
        }
        PhysicalNode optimizedPlan = physicalPlan(ctx, bqlExpr);
        PipelineNode plan = PipelineRewriter.rewrite(ctx, bind(optimizedPlan, parameters), optimizedPlan);
        SortOrderValidator.validate(ctx, optimizedPlan, plan);
        if (usePlanCache) {
            planCache.put(metadata.namespace(), metadata.uuid(), shapeHash, plan);
        }
        return plan;
    }

    /**
     * Plans a BQL expression into a filter plan: one full scan that tests every condition and uses
     * no bucket index. Vector search filters its candidates with it. A filter plan has its own plan
     * cache entry, apart from the plan of the same query.
     *
     * @param context      the context providing the current time for TTL checks
     * @param metadata     the bucket metadata containing index definitions
     * @param bqlExpr      the parsed BQL expression (AST)
     * @param parameters   the extracted parameter values for binding to the plan
     * @param usePlanCache if true, attempts to retrieve a cached plan or caches the newly created plan
     * @param maxTTL       maximum time-to-live in milliseconds for cached plans
     * @return the full scan, or null if the query matches nothing
     */
    public FullScanNode planFilter(
            Context context,
            BucketMetadata metadata,
            BqlExpr bqlExpr,
            List<BqlValue> parameters,
            boolean usePlanCache,
            long maxTTL
    ) {
        long shapeHash = QueryShape.computeFilter(bqlExpr);
        PlanCache.CachedPlan cachedPlan = lookup(context, metadata, shapeHash, usePlanCache, maxTTL);
        if (cachedPlan != null) {
            // Every entry under a filter plan key is a full scan
            return (FullScanNode) cachedPlan.plan();
        }

        PlannerContext ctx = new PlannerContext(metadata);
        ctx.setCollatorCache(collatorCache);
        PhysicalNode optimizedPlan = physicalPlan(ctx, bqlExpr);
        FullScanNode plan = PipelineRewriter.rewriteAsFullScan(ctx, bind(optimizedPlan, parameters), optimizedPlan);
        if (usePlanCache) {
            planCache.put(metadata.namespace(), metadata.uuid(), shapeHash, plan);
        }
        return plan;
    }

    // Returns the cached entry for the shape, or null if the cache is off, has no entry or the
    // entry has expired.
    private PlanCache.CachedPlan lookup(Context context, BucketMetadata metadata, long shapeHash, boolean usePlanCache, long maxTTL) {
        if (!usePlanCache) {
            return null;
        }
        PlanCache.CachedPlan cachedPlan = planCache.get(metadata.namespace(), metadata.uuid(), shapeHash);
        if (cachedPlan != null && !(context.now() >= cachedPlan.insertedAt() + maxTTL)) {
            metrics.incrementPlanCacheHits();
            return cachedPlan;
        }
        // An expired entry is a miss.
        metrics.incrementPlanCacheMisses();
        return null;
    }

    // Builds the optimized physical plan of the expression.
    private PhysicalNode physicalPlan(PlannerContext ctx, BqlExpr bqlExpr) {
        LogicalNode logicalPlan = logicalPlanner.planAndValidate(bqlExpr);
        PhysicalNode physicalPlan = physicalPlanner.plan(ctx, logicalPlan);
        return optimizer.optimize(ctx, physicalPlan);
    }

    // Creates a parameterized pipeline context with the bindings of the plan.
    private PipelineContext bind(PhysicalNode optimizedPlan, List<BqlValue> parameters) {
        Map<Integer, List<ParamBinding>> bindings = PhysicalPlanParameterBinder.bind(optimizedPlan, parameters);
        return new PipelineContext(bindings, parameters);
    }
}
