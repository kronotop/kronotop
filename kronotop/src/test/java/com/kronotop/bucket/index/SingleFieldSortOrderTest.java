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

import static org.junit.jupiter.api.Assertions.assertEquals;

class SingleFieldSortOrderTest {

    private static SingleFieldIndexDefinition index(String selector, SortDirection direction) {
        return SingleFieldIndexDefinition.create("idx", selector, BsonType.INT32,
                direction, NullPosition.FIRST, false, IndexStatus.WAITING, null, false);
    }

    private static SortField asc(String field) {
        return new SortField(field, SortDirection.ASC);
    }

    private static SortField desc(String field) {
        return new SortField(field, SortDirection.DESC);
    }

    @Test
    void shouldReturnForwardWhenDirectionMatchesIndex() {
        // Behavior: The index is on age ASC. SORTBY age ASC has the same direction, so the result
        // is FORWARD.
        assertEquals(ScanDirection.FORWARD,
                SingleFieldSortOrder.resolve(index("age", SortDirection.ASC), List.of(asc("age"))));
    }

    @Test
    void shouldReturnReverseWhenDirectionIsOpposite() {
        // Behavior: The index is on age ASC. SORTBY age DESC is the opposite direction, so the
        // result is REVERSE.
        assertEquals(ScanDirection.REVERSE,
                SingleFieldSortOrder.resolve(index("age", SortDirection.ASC), List.of(desc("age"))));
    }

    @Test
    void shouldReturnForwardWhenDescIndexMatchesDescSort() {
        // Behavior: The index is on age DESC. SORTBY age DESC has the same direction, so the result
        // is FORWARD.
        assertEquals(ScanDirection.FORWARD,
                SingleFieldSortOrder.resolve(index("age", SortDirection.DESC), List.of(desc("age"))));
    }

    @Test
    void shouldReturnNoneWhenIndexIsOnAnotherField() {
        // Behavior: The index is on age ASC. SORTBY score ASC names another field, so the result
        // is NONE.
        assertEquals(ScanDirection.NONE,
                SingleFieldSortOrder.resolve(index("age", SortDirection.ASC), List.of(asc("score"))));
    }

    @Test
    void shouldReturnNoneWhenSortByHasTwoFields() {
        // Behavior: The index is on age ASC. SORTBY age ASC, score ASC has a second field that the
        // index does not sort by, so the result is NONE.
        assertEquals(ScanDirection.NONE,
                SingleFieldSortOrder.resolve(index("age", SortDirection.ASC), List.of(asc("age"), asc("score"))));
    }
}
