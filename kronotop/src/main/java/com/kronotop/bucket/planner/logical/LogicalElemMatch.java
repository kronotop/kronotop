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

package com.kronotop.bucket.planner.logical;

import com.kronotop.bucket.bql.ast.ElemMatchForm;

/**
 * Matches when at least one element of an array selector matches the sub-plan.
 * The selector points at the array, and the sub-plan holds the condition each
 * element is tested against. The form tells which elements the condition applies to.
 */
public record LogicalElemMatch(String selector, LogicalNode subPlan, ElemMatchForm form) implements LogicalNode {

    /**
     * Returns a copy of this node with the given sub-plan.
     *
     * @param newSubPlan the sub-plan of the copy
     * @return the copy
     */
    public LogicalElemMatch withSubPlan(LogicalNode newSubPlan) {
        return new LogicalElemMatch(selector, newSubPlan, form);
    }
}
