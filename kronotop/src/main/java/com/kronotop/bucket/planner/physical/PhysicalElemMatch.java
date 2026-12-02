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

package com.kronotop.bucket.planner.physical;

import com.kronotop.bucket.bql.ast.ElemMatchForm;

import java.util.Objects;

public record PhysicalElemMatch(int id, String selector, PhysicalNode subPlan,
                                ElemMatchForm form) implements PhysicalNode {

    /**
     * Returns a copy of this node with the given ID and sub-plan.
     *
     * @param newId      the ID of the copy
     * @param newSubPlan the sub-plan of the copy
     * @return the copy
     */
    public PhysicalElemMatch withSubPlan(int newId, PhysicalNode newSubPlan) {
        return new PhysicalElemMatch(newId, selector, newSubPlan, form);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (!(obj instanceof PhysicalElemMatch other)) return false;
        return Objects.equals(selector, other.selector) &&
                Objects.equals(subPlan, other.subPlan) &&
                form == other.form;
        // Note: id is intentionally excluded from comparison
    }

    @Override
    public int hashCode() {
        return Objects.hash(selector, subPlan, form);
        // Note: id is intentionally excluded from hash
    }
}
