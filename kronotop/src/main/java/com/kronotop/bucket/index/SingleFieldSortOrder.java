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

import com.kronotop.bucket.SortField;

import java.util.List;

/**
 * Decides whether a single-field index scan returns entries in the SORTBY order.
 * <p>
 * An index on age keeps its entries sorted by age. SORTBY must name that field and no other:
 * <pre>
 * SORTBY age           works
 * SORTBY score         fails, the index is not on score
 * SORTBY age, score    fails, the index does not sort by score
 * </pre>
 * The scan runs forward when the SORTBY direction equals the index direction, and in reverse
 * when it is the opposite.
 */
public final class SingleFieldSortOrder {

    private SingleFieldSortOrder() {
    }

    /**
     * Returns the scan direction that makes a single-field index return its entries in the SORTBY order.
     *
     * @param index  the single-field index definition
     * @param sortBy the SORTBY fields in the given order
     * @return the scan direction, or {@link ScanDirection#NONE} if the index cannot provide the order
     */
    public static ScanDirection resolve(SingleFieldIndexDefinition index, List<SortField> sortBy) {
        if (sortBy.size() != 1) {
            return ScanDirection.NONE;
        }
        SortField sortField = sortBy.getFirst();
        if (!index.selector().equals(sortField.field())) {
            return ScanDirection.NONE;
        }
        return index.sortDirection() == sortField.direction() ? ScanDirection.FORWARD : ScanDirection.REVERSE;
    }
}
