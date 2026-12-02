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

import com.kronotop.bucket.SortField;
import com.kronotop.bucket.planner.physical.PhysicalNode;
import com.kronotop.bucket.planner.physical.PhysicalPlanValidationException;
import com.kronotop.bucket.planner.physical.PlannerContext;
import com.kronotop.bucket.planner.physical.UnsupportedSortRule;

import java.util.List;

/**
 * Checks that a pipeline plan returns its results in the SORTBY order. The node at the root of the
 * plan drives the scan, so that node alone decides the order.
 */
public final class SortOrderValidator {

    private SortOrderValidator() {
    }

    /**
     * Validates the SORTBY order of a rewritten plan.
     *
     * @param ctx          the planner context with the SORTBY fields
     * @param physicalPlan the optimized physical plan, used to describe a violation
     * @param pipelinePlan the pipeline plan rewritten from {@code physicalPlan}, or null if the query
     *                     matches nothing
     * @throws PhysicalPlanValidationException if the plan does not return its results in the SORTBY order
     */
    public static void validate(PlannerContext ctx, PhysicalNode physicalPlan, PipelineNode pipelinePlan) {
        List<SortField> sortBy = ctx.getSortBy();
        if (sortBy.isEmpty() || pipelinePlan == null) {
            return;
        }
        if (PipelineRewriter.providesSortOrder(pipelinePlan, sortBy)) {
            return;
        }
        throw new PhysicalPlanValidationException(UnsupportedSortRule.describe(ctx, physicalPlan));
    }
}
