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

package com.kronotop.bucket.optimizer;

import com.kronotop.bucket.planner.physical.*;

/**
 * Base class for rules that rewrite AND nodes. It also applies the rule inside NOT, $elemMatch and
 * OR nodes, so nested AND nodes are rewritten too.
 */
abstract class AndOptimizationRule implements PhysicalOptimizationRule {

    @Override
    public final PhysicalNode apply(PlannerContext context, PhysicalNode node) {
        return switch (node) {
            case PhysicalAnd and -> optimizeAnd(context, and);
            case PhysicalNot not -> new PhysicalNot(context.nextId(), apply(context, not.child()));
            case PhysicalElemMatch elemMatch ->
                    elemMatch.withSubPlan(context.nextId(), apply(context, elemMatch.subPlan()));
            case PhysicalOr or -> new PhysicalOr(
                    context.nextId(),
                    or.children().stream()
                            .map(child -> apply(context, child))
                            .toList()
            );
            default -> node; // No optimization for other nodes
        };
    }

    /**
     * Returns the rewritten AND node. The implementation must apply the rule to the children of the AND.
     */
    protected abstract PhysicalNode optimizeAnd(PlannerContext context, PhysicalAnd and);
}
