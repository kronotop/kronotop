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

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

/**
 * Decides whether a compound index scan returns entries in the SORTBY order.
 * <p>
 * An index on (a, b, c) keeps its entries sorted by a, then b, then c. SORTBY must name the
 * index fields from the left and skip none:
 * <pre>
 * SORTBY a       works
 * SORTBY a, b    works
 * SORTBY b       fails, a comes first
 * SORTBY a, c    fails, b is skipped
 * </pre>
 * A field with an EQ filter does not count, because every entry in the scan has the same value
 * there. With a = 1, SORTBY b and SORTBY b, c work.
 * <p>
 * The scan runs forward when every SORTBY direction equals the index direction, and in reverse
 * when every direction is the opposite. Mixed directions fail.
 * <p>
 * An index with a multi-key field cannot sort by two or more fields. A multi-key field stores
 * one entry for each array element, so one document can have several entries. With an index on
 * (tags, age), the document {@code {tags: ["a", "z"], age: 5}} has the entries (a, 5) and
 * (z, 5), and the scan finds it in two places.
 */
public final class CompoundSortOrder {

    private CompoundSortOrder() {
    }

    /**
     * Returns the scan direction that makes a compound index return its entries in the SORTBY order.
     *
     * @param index       the compound index definition
     * @param eqSelectors the index fields that the scan fixes to one value with an EQ filter
     * @param sortBy      the SORTBY fields in the given order
     * @return the scan direction, or {@link ScanDirection#NONE} if the index cannot provide the order
     */
    public static ScanDirection resolve(CompoundIndexDefinition index, Set<String> eqSelectors, List<SortField> sortBy) {
        // A multi-key field stores one entry per array element, so the same document appears more
        // than once in the index.
        if (sortBy.size() > 1 && hasMultiKeyField(index)) {
            return ScanDirection.NONE;
        }

        // A field with an EQ filter has one value, so it is already sorted.
        List<CompoundIndexField> indexFields = withoutEqFilter(index.fields(), CompoundIndexField::selector, eqSelectors);
        List<SortField> sortFields = withoutEqFilter(sortBy, SortField::field, eqSelectors);

        if (!isLeftPrefix(indexFields, sortFields)) {
            return ScanDirection.NONE;
        }
        return commonDirection(indexFields, sortFields);
    }

    private static boolean hasMultiKeyField(CompoundIndexDefinition index) {
        for (CompoundIndexField field : index.fields()) {
            if (field.multiKey()) {
                return true;
            }
        }
        return false;
    }

    // Returns the fields without an EQ filter, in the same order.
    private static <T> List<T> withoutEqFilter(List<T> fields, Function<T, String> selector, Set<String> eqSelectors) {
        List<T> result = new ArrayList<>(fields.size());
        for (T field : fields) {
            if (!eqSelectors.contains(selector.apply(field))) {
                result.add(field);
            }
        }
        return result;
    }

    // Returns true if sortFields names the first index fields in the same order.
    private static boolean isLeftPrefix(List<CompoundIndexField> indexFields, List<SortField> sortFields) {
        if (sortFields.size() > indexFields.size()) {
            return false;
        }
        for (int i = 0; i < sortFields.size(); i++) {
            if (!indexFields.get(i).selector().equals(sortFields.get(i).field())) {
                return false;
            }
        }
        return true;
    }

    // Returns the scan direction that every SORTBY field needs, or NONE if two fields need
    // different directions.
    private static ScanDirection commonDirection(List<CompoundIndexField> indexFields, List<SortField> sortFields) {
        if (sortFields.isEmpty()) {
            return ScanDirection.FORWARD;
        }
        ScanDirection direction = scanDirection(indexFields.getFirst(), sortFields.getFirst());
        for (int i = 1; i < sortFields.size(); i++) {
            if (scanDirection(indexFields.get(i), sortFields.get(i)) != direction) {
                return ScanDirection.NONE;
            }
        }
        return direction;
    }

    private static ScanDirection scanDirection(CompoundIndexField indexField, SortField sortField) {
        return indexField.sortDirection() == sortField.direction() ? ScanDirection.FORWARD : ScanDirection.REVERSE;
    }
}
