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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

/**
 * Decides whether a scan of a compound index returns its entries in the SORTBY order.
 * <p>
 * An index on (a, b) sorts its entries by a. Entries with the same a are sorted by b:
 * <pre>
 * (1, 5) (1, 9) (2, 3) (2, 7)
 * </pre>
 * A scan reads the entries in this order, so SORTBY has to follow the index fields from the left:
 * <pre>
 * SORTBY a       works
 * SORTBY a, b    works
 * SORTBY b       fails, b comes out as 5, 9, 3, 7
 * </pre>
 * SORTBY cannot skip an index field either. On an index on (a, b, c), SORTBY a, c fails.
 * <p>
 * An EQ filter takes its field out of this rule. With a = 1 the scan reads only (1, 5) (1, 9).
 * Every entry has the same a, so the entries are sorted by b:
 * <pre>
 * a = 1, SORTBY b       works
 * a = 1, SORTBY a, b    works
 * </pre>
 * Each index field is ASC or DESC. The scan runs forward if every SORTBY field has the direction
 * of its index field, and in reverse if every one has the opposite direction. A mix of the two
 * fails.
 * <p>
 * An index with a multi-key field cannot sort by two or more fields. A multi-key field stores one
 * entry for each array element, so one document can have several entries.
 */
public final class CompoundSortOrder {

    private CompoundSortOrder() {
    }

    /**
     * Returns the direction in which one scan has to read the index to return its entries in the
     * SORTBY order.
     *
     * @param index       the compound index
     * @param eqSelectors the index fields that have an EQ filter in the query
     * @param sortBy      the SORTBY fields, in the order the query names them
     * @return the scan direction, or {@link ScanDirection#NONE} if the scan cannot return the SORTBY order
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

    /**
     * Returns the scan direction for scans that differ only in the EQ value of one index field, such
     * as the scans of an $in filter.
     * <p>
     * The engine runs the scans in the order of the values. With the values 1 and 2 on the index
     * from the class comment:
     * <pre>
     * scan a = 1    (1, 5) (1, 9)
     * scan a = 2    (2, 3) (2, 7)
     * </pre>
     * The result is sorted by a. It is sorted by b only inside one scan:
     * <pre>
     * SORTBY a       works
     * SORTBY a, b    works
     * SORTBY b       fails, b comes out as 5, 9, 3, 7
     * </pre>
     * An index with a multi-key field always fails, because a document with a = [1, 2] is in both
     * scans.
     *
     * @param index       the compound index
     * @param eqSelectors the index fields that have an EQ filter in the query
     * @param valueField  the index field whose EQ value differs between the scans
     * @param sortBy      the SORTBY fields, in the order the query names them
     * @return the direction of every scan, or {@link ScanDirection#NONE} if the scans cannot return the SORTBY order
     */
    public static ScanDirection resolvePerValue(CompoundIndexDefinition index, Set<String> eqSelectors,
                                                String valueField, List<SortField> sortBy) {
        if (!isFirstUnfixedSortField(valueField, eqSelectors, sortBy)) {
            return ScanDirection.NONE;
        }
        return resolveOneValue(index, eqSelectors, valueField, sortBy);
    }

    /**
     * Returns the scan direction for scans that differ only in the EQ value of one index field, when
     * the engine merges the scans into one result.
     *
     * @param index       the compound index
     * @param eqSelectors the index fields that have an EQ filter in the query
     * @param valueField  the index field whose EQ value differs between the scans
     * @param sortBy      the SORTBY fields, in the order the query names them
     * @return the direction of every scan, or {@link ScanDirection#NONE} if the merged result cannot follow the SORTBY order
     */
    public static ScanDirection resolveMerged(CompoundIndexDefinition index, Set<String> eqSelectors,
                                              String valueField, List<SortField> sortBy) {
        // The merge orders entries by the remaining index fields, then by ObjectId. It never
        // orders them by the value field.
        //   Index on (a, b), scan a = 1: (1, 5) (1, 9), scan a = 2: (2, 5) (2, 7)
        //   - SORTBY b: works, b comes out as 5, 5, 7, 9.
        //   - SORTBY b, a: fails, the two entries with b = 5 come out in ObjectId order, not in
        //     a order.
        for (SortField sortField : sortBy) {
            if (sortField.field().equals(valueField)) {
                return ScanDirection.NONE;
            }
        }
        return resolveOneValue(index, eqSelectors, valueField, sortBy);
    }

    // Returns the scan direction of one scan, which has an EQ filter on the value field.
    private static ScanDirection resolveOneValue(CompoundIndexDefinition index, Set<String> eqSelectors,
                                                 String valueField, List<SortField> sortBy) {
        // A document with a = [1, 2] is in the scan of a = 1 and in the scan of a = 2.
        if (hasMultiKeyField(index)) {
            return ScanDirection.NONE;
        }
        Set<String> fixedSelectors = new HashSet<>(eqSelectors);
        fixedSelectors.add(valueField);
        return resolve(index, fixedSelectors, sortBy);
    }

    /**
     * Returns true if the value field is the first SORTBY field, not counting the fields with an EQ
     * filter. Also returns true if SORTBY names only fields with an EQ filter.
     * <pre>
     * Filters a = 1 and b $in [5, 9]. The scans run in the order of b:
     * SORTBY b       true
     * SORTBY a, b    true, a has one value
     * SORTBY a       true, a has one value
     * SORTBY c, b    false, c is not sorted across the scans
     * </pre>
     */
    private static boolean isFirstUnfixedSortField(String valueField, Set<String> eqSelectors, List<SortField> sortBy) {
        for (SortField sortField : sortBy) {
            if (sortField.field().equals(valueField)) {
                return true;
            }
            if (!eqSelectors.contains(sortField.field())) {
                return false;
            }
        }
        return true;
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
