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
import org.bson.BsonType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CompoundSortOrderTest {

    private static CompoundIndexField field(String selector, SortDirection direction, boolean multiKey) {
        return new CompoundIndexField(selector, BsonType.INT32, direction, NullPosition.FIRST, multiKey);
    }

    private static CompoundIndexDefinition index(CompoundIndexField... fields) {
        return CompoundIndexDefinition.create("idx", List.of(fields), IndexStatus.WAITING);
    }

    private static SortField asc(String field) {
        return new SortField(field, SortDirection.ASC);
    }

    private static SortField desc(String field) {
        return new SortField(field, SortDirection.DESC);
    }

    @Test
    void shouldReturnForwardWhenDirectionsMatchIndex() {
        // Behavior: The index is (status ASC, age DESC). SORTBY status ASC, age DESC has the same
        // directions, so the result is FORWARD.
        CompoundIndexDefinition index = index(
                field("status", SortDirection.ASC, false), field("age", SortDirection.DESC, false));

        assertEquals(ScanDirection.FORWARD,
                CompoundSortOrder.resolve(index, Set.of(), List.of(asc("status"), desc("age"))));
    }

    @Test
    void shouldReturnReverseWhenAllDirectionsAreOpposite() {
        // Behavior: The index is (status ASC, age DESC). SORTBY status DESC, age ASC is the opposite
        // on every field, so the result is REVERSE.
        CompoundIndexDefinition index = index(
                field("status", SortDirection.ASC, false), field("age", SortDirection.DESC, false));

        assertEquals(ScanDirection.REVERSE,
                CompoundSortOrder.resolve(index, Set.of(), List.of(desc("status"), asc("age"))));
    }

    @Test
    void shouldReturnNoneWhenDirectionsAreMixed() {
        // Behavior: The index is (status ASC, age DESC). SORTBY status ASC, age ASC matches the
        // first field and is the opposite on the second, so the result is NONE.
        CompoundIndexDefinition index = index(
                field("status", SortDirection.ASC, false), field("age", SortDirection.DESC, false));

        assertEquals(ScanDirection.NONE,
                CompoundSortOrder.resolve(index, Set.of(), List.of(asc("status"), asc("age"))));
    }

    @Test
    void shouldReturnForwardWhenDescIndexMatchesDescSort() {
        // Behavior: The index is (status DESC, age DESC). SORTBY status DESC, age DESC has the same
        // directions, so the result is FORWARD.
        CompoundIndexDefinition index = index(
                field("status", SortDirection.DESC, false), field("age", SortDirection.DESC, false));

        assertEquals(ScanDirection.FORWARD,
                CompoundSortOrder.resolve(index, Set.of(), List.of(desc("status"), desc("age"))));
    }

    @Test
    void shouldReturnReverseWhenDescIndexGetsAscSort() {
        // Behavior: The index is (status DESC, age DESC). SORTBY status ASC, age ASC is the opposite
        // on every field, so the result is REVERSE.
        CompoundIndexDefinition index = index(
                field("status", SortDirection.DESC, false), field("age", SortDirection.DESC, false));

        assertEquals(ScanDirection.REVERSE,
                CompoundSortOrder.resolve(index, Set.of(), List.of(asc("status"), asc("age"))));
    }

    @Test
    void shouldReturnNoneWhenFieldOrderDiffers() {
        // Behavior: The index is (status ASC, age ASC). SORTBY age ASC, status ASC lists the fields in another
        // order, so the result is NONE.
        CompoundIndexDefinition index = index(
                field("status", SortDirection.ASC, false), field("age", SortDirection.ASC, false));

        assertEquals(ScanDirection.NONE,
                CompoundSortOrder.resolve(index, Set.of(), List.of(asc("age"), asc("status"))));
    }

    @Test
    void shouldReturnNoneWhenSortByHasMoreFieldsThanIndex() {
        // Behavior: The index is (status ASC, age ASC). SORTBY status ASC, age ASC, city ASC has a
        // third field that the index does not have, so the result is NONE.
        CompoundIndexDefinition index = index(
                field("status", SortDirection.ASC, false), field("age", SortDirection.ASC, false));

        assertEquals(ScanDirection.NONE,
                CompoundSortOrder.resolve(index, Set.of(), List.of(asc("status"), asc("age"), asc("city"))));
    }

    @Test
    void shouldSkipFieldsWithEqFilter() {
        // Behavior: The index is (city ASC, status ASC, age ASC) and city has an EQ filter. SORTBY status ASC, age ASC
        // matches the fields after city, so the result is FORWARD.
        CompoundIndexDefinition index = index(
                field("city", SortDirection.ASC, false),
                field("status", SortDirection.ASC, false),
                field("age", SortDirection.ASC, false));

        assertEquals(ScanDirection.FORWARD,
                CompoundSortOrder.resolve(index, Set.of("city"), List.of(asc("status"), asc("age"))));
    }

    @Test
    void shouldSkipSortFieldWithEqFilter() {
        // Behavior: The index is (city ASC, status ASC) and city has an EQ filter. SORTBY city, status
        // starts with the filtered field. Every entry has the same city, so the result is FORWARD.
        CompoundIndexDefinition index = index(
                field("city", SortDirection.ASC, false), field("status", SortDirection.ASC, false));

        assertEquals(ScanDirection.FORWARD,
                CompoundSortOrder.resolve(index, Set.of("city"), List.of(asc("city"), asc("status"))));
    }

    @Test
    void shouldReturnForwardWhenEverySortFieldHasEqFilter() {
        // Behavior: The index is (city ASC, status ASC) and city has an EQ filter. SORTBY city DESC
        // names only the filtered field. Every entry has the same city, so the result is FORWARD.
        CompoundIndexDefinition index = index(
                field("city", SortDirection.ASC, false), field("status", SortDirection.ASC, false));

        assertEquals(ScanDirection.FORWARD,
                CompoundSortOrder.resolve(index, Set.of("city"), List.of(desc("city"))));
    }

    @Test
    void shouldReturnNoneWhenUnfilteredFieldComesBeforeSortField() {
        // Behavior: The index is (a, b, c) and only a has an EQ filter. SORTBY c skips b, which has
        // no filter, so the result is NONE.
        CompoundIndexDefinition index = index(
                field("a", SortDirection.ASC, false),
                field("b", SortDirection.ASC, false),
                field("c", SortDirection.ASC, false));

        assertEquals(ScanDirection.NONE,
                CompoundSortOrder.resolve(index, Set.of("a"), List.of(asc("c"))));
    }

    @Test
    void shouldReturnNoneForMultiKeyIndexWithTwoSortFields() {
        // Behavior: The index is (status, tags) and tags is multi-key. SORTBY status, tags has two
        // fields, so the result is NONE.
        CompoundIndexDefinition index = index(
                field("status", SortDirection.ASC, false), field("tags", SortDirection.ASC, true));

        assertEquals(ScanDirection.NONE,
                CompoundSortOrder.resolve(index, Set.of(), List.of(asc("status"), asc("tags"))));
    }

    @Test
    void shouldReturnForwardForMultiKeyIndexWithOneSortField() {
        // Behavior: The index is (status ASC, tags ASC) and tags is multi-key. SORTBY status ASC has
        // one field, so the multi-key rule does not apply and the result is FORWARD.
        CompoundIndexDefinition index = index(
                field("status", SortDirection.ASC, false), field("tags", SortDirection.ASC, true));

        assertEquals(ScanDirection.FORWARD,
                CompoundSortOrder.resolve(index, Set.of(), List.of(asc("status"))));
    }

    @Test
    void shouldResolvePerValueWhenValueFieldLeadsSortBy() {
        // Behavior: The index is (status ASC, age ASC) and the scans differ in their status value.
        // SORTBY status ASC, age ASC starts with status, so the result is FORWARD.
        CompoundIndexDefinition index = index(
                field("status", SortDirection.ASC, false), field("age", SortDirection.ASC, false));

        assertEquals(ScanDirection.FORWARD,
                CompoundSortOrder.resolvePerValue(index, Set.of(), "status", List.of(asc("status"), asc("age"))));
    }

    @Test
    void shouldResolvePerValueWhenEqFieldsComeBeforeValueField() {
        // Behavior: The index is (status ASC, age ASC). Every scan has an EQ filter on status and
        // the scans differ in their age value. SORTBY status ASC, age ASC skips status and reaches
        // age, so the result is FORWARD.
        CompoundIndexDefinition index = index(
                field("status", SortDirection.ASC, false), field("age", SortDirection.ASC, false));

        assertEquals(ScanDirection.FORWARD,
                CompoundSortOrder.resolvePerValue(index, Set.of("status"), "age", List.of(asc("status"), asc("age"))));
    }

    @Test
    void shouldReturnNoneForPerValueWhenSortFieldHasNoEqFilter() {
        // Behavior: The index is (status ASC, age ASC) and the scans differ in their status value.
        // SORTBY age ASC names a field with no EQ filter before status, so the result is NONE.
        CompoundIndexDefinition index = index(
                field("status", SortDirection.ASC, false), field("age", SortDirection.ASC, false));

        assertEquals(ScanDirection.NONE,
                CompoundSortOrder.resolvePerValue(index, Set.of(), "status", List.of(asc("age"))));
    }

    @Test
    void shouldReturnNoneForPerValueOnMultiKeyIndex() {
        // Behavior: The index is (status, tags) and tags is multi-key. The scans differ in their
        // status value. SORTBY status ASC gives NONE, because the index has a multi-key field.
        CompoundIndexDefinition index = index(
                field("status", SortDirection.ASC, false), field("tags", SortDirection.ASC, true));

        assertEquals(ScanDirection.NONE,
                CompoundSortOrder.resolvePerValue(index, Set.of(), "status", List.of(asc("status"))));
    }
}
