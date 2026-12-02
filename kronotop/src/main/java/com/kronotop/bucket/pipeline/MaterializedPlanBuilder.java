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

import com.kronotop.Context;
import com.kronotop.bucket.BucketMetadata;
import com.kronotop.bucket.Planner;
import com.kronotop.bucket.bql.BqlParser;
import com.kronotop.bucket.bql.ParameterExtractor;
import com.kronotop.bucket.bql.ast.BqlExpr;
import com.kronotop.bucket.bql.ast.BqlValue;

import java.util.List;

/**
 * Builds a {@link MaterializedScanNode} from a {@link CandidateSupplier} and a BQL filter.
 * Plans the filter as a filter plan and wraps the supplier into a scan node compatible with the
 * standard pipeline executor.
 */
public class MaterializedPlanBuilder {
    /**
     * Builds a materialized plan from a candidate supplier and a BQL filter.
     *
     * @param context          the application context
     * @param metadata         the bucket metadata for query planning
     * @param planner          the query planner
     * @param filterBytes      the BQL filter as raw bytes
     * @param supplier         the candidate supplier that delivers document locations on demand
     * @param planCacheEnabled whether to use the plan cache
     * @param planCacheMaxTtl  plan cache TTL in milliseconds
     * @return the materialized plan, or null if the filter is contradictory
     */
    public static MaterializedPlan build(
            Context context,
            BucketMetadata metadata,
            Planner planner,
            byte[] filterBytes,
            CandidateSupplier supplier,
            boolean planCacheEnabled,
            long planCacheMaxTtl) {

        // Plan the BQL filter as a filter plan, which uses no bucket index
        BqlExpr expr = BqlParser.parse(filterBytes);
        List<BqlValue> parameters = ParameterExtractor.extract(expr);
        FullScanNode filterPlan = planner.planFilter(context, metadata, expr, parameters, planCacheEnabled, planCacheMaxTtl);

        if (filterPlan == null) {
            // Contradictory filter
            return null;
        }

        // The candidates come from the supplier, so only the filter of the plan is used
        MaterializedScanNode scanNode = new MaterializedScanNode(filterPlan.id(), supplier, filterPlan.predicate());
        return new MaterializedPlan(scanNode, parameters);
    }
}
