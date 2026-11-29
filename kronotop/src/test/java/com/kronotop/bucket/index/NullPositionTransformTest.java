/*
 * Copyright (c) 2023-2026 Burak Sezer
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package com.kronotop.bucket.index;

import com.apple.foundationdb.tuple.ByteArrayUtil;
import com.apple.foundationdb.tuple.Tuple;
import org.bson.BsonType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import static org.junit.jupiter.api.Assertions.*;

class NullPositionTransformTest {
    private static final String INDEX_TYPE_TEST_DATA =
            "com.kronotop.bucket.index.SortDirectionTransformTest#indexTypeTestData";
    private static final byte[] NULL = new byte[]{0x00};
    private static final byte[] DESC_NULL = new byte[]{(byte) 0xFF, (byte) 0xFF};

    @ParameterizedTest(name = "{0}")
    @MethodSource(INDEX_TYPE_TEST_DATA)
    void shouldSortNullAfterEveryIndexTypeWhenAscAndNullsLast(BsonType bsonType, Object smaller, Object larger) {
        // Behavior: apply gets a Java null for an ascending field with nulls last. For each supported index type,
        // the bytes it returns sort after the packed smaller value and the packed larger value of that type.
        byte[] applied = (byte[]) NullPositionTransform.apply(null, SortDirection.ASC, NullPosition.LAST);

        assertTrue(ByteArrayUtil.compareUnsigned(applied, Tuple.from(smaller).pack()) > 0);
        assertTrue(ByteArrayUtil.compareUnsigned(applied, Tuple.from(larger).pack()) > 0);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource(INDEX_TYPE_TEST_DATA)
    void shouldSortNullBeforeEveryIndexTypeWhenDescAndNullsFirst(BsonType bsonType, Object smaller, Object larger) {
        // Behavior: apply gets the descending null for a descending field with nulls first. For each supported
        // index type, the bytes it returns sort before the smaller and the larger value of that type, both in
        // descending form.
        byte[] applied = (byte[]) NullPositionTransform.apply(DESC_NULL, SortDirection.DESC, NullPosition.FIRST);
        byte[] smallerApplied = (byte[]) SortDirectionTransform.apply(smaller, SortDirection.DESC);
        byte[] largerApplied = (byte[]) SortDirectionTransform.apply(larger, SortDirection.DESC);

        assertTrue(ByteArrayUtil.compareUnsigned(applied, smallerApplied) < 0);
        assertTrue(ByteArrayUtil.compareUnsigned(applied, largerApplied) < 0);
    }

    @Test
    void shouldRevertNullWhenAscAndNullsLast() {
        // Behavior: For an ascending field with nulls last, apply turns a Java null into the nulls-last bytes.
        // revert with the same options turns those bytes into the packed null.
        byte[] applied = (byte[]) NullPositionTransform.apply(null, SortDirection.ASC, NullPosition.LAST);

        assertArrayEquals(NULL, NullPositionTransform.revert(applied, SortDirection.ASC, NullPosition.LAST));
    }

    @Test
    void shouldRevertNullWhenDescAndNullsFirst() {
        // Behavior: For a descending field with nulls first, apply turns the descending null into the nulls-first
        // bytes. revert with the same options returns the descending null.
        byte[] applied = (byte[]) NullPositionTransform.apply(DESC_NULL, SortDirection.DESC, NullPosition.FIRST);

        assertArrayEquals(DESC_NULL, NullPositionTransform.revert(applied, SortDirection.DESC, NullPosition.FIRST));
    }

    @Test
    void shouldKeepNullAtDefaultPosition() {
        // Behavior: apply leaves a null alone when it already sits where the field wants it. It returns a Java
        // null for an ascending field with nulls first, and the same descending null for a descending field with
        // nulls last.
        assertNull(NullPositionTransform.apply(null, SortDirection.ASC, NullPosition.FIRST));
        assertArrayEquals(DESC_NULL,
                (byte[]) NullPositionTransform.apply(DESC_NULL, SortDirection.DESC, NullPosition.LAST));
    }

    @Test
    void shouldKeepNonNullValue() {
        // Behavior: The string "kronotop" is not null, so nothing changes. For an ascending field with nulls
        // last, apply returns the string and revert returns its packed bytes. For a descending field with nulls
        // first, apply and revert return its descending bytes.
        byte[] asc = Tuple.from("kronotop").pack();
        byte[] desc = (byte[]) SortDirectionTransform.apply("kronotop", SortDirection.DESC);

        assertEquals("kronotop", NullPositionTransform.apply("kronotop", SortDirection.ASC, NullPosition.LAST));
        assertArrayEquals(asc, NullPositionTransform.revert(asc, SortDirection.ASC, NullPosition.LAST));
        assertArrayEquals(desc,
                (byte[]) NullPositionTransform.apply(desc, SortDirection.DESC, NullPosition.FIRST));
        assertArrayEquals(desc, NullPositionTransform.revert(desc, SortDirection.DESC, NullPosition.FIRST));
    }

    @Test
    void shouldReturnNullWhenRevertedValueIsNull() {
        // Behavior: revert gets a Java null for an ascending field with nulls last and returns null.
        assertNull(NullPositionTransform.revert(null, SortDirection.ASC, NullPosition.LAST));
    }
}
