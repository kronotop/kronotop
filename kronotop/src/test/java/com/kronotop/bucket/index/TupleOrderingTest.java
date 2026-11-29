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

import com.apple.foundationdb.tuple.ByteArrayUtil;
import com.apple.foundationdb.tuple.Tuple;
import org.bson.BsonTimestamp;
import org.bson.BsonType;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class TupleOrderingTest {
    private static final byte[] NULL = new byte[]{0x00};

    static Stream<Arguments> indexTypeTestData() {
        return Stream.of(
                Arguments.of(BsonType.INT32, 1988, 2026),
                Arguments.of(BsonType.INT64, 1988L, 2026L),
                Arguments.of(BsonType.DOUBLE, 19.88, 20.26),
                Arguments.of(BsonType.STRING, "apple", "banana"),
                Arguments.of(BsonType.BOOLEAN, false, true),
                Arguments.of(
                        BsonType.BINARY,
                        "apple".getBytes(StandardCharsets.UTF_8),
                        "banana".getBytes(StandardCharsets.UTF_8)
                ),
                Arguments.of(
                        BsonType.DATE_TIME,
                        Instant.parse("1988-01-01T00:00:00Z").toEpochMilli(),
                        Instant.parse("2026-01-01T00:00:00Z").toEpochMilli()
                ),
                Arguments.of(
                        BsonType.TIMESTAMP,
                        new BsonTimestamp(1988, 0).getValue(),
                        new BsonTimestamp(2026, 0).getValue()
                ),
                Arguments.of(
                        BsonType.OBJECT_ID,
                        new ObjectId(1988, 0).toByteArray(),
                        new ObjectId(2026, 0).toByteArray()
                )
        );
    }

    @Test
    void shouldReturnGivenValueWhenAscAndNullsFirst() {
        // Behavior: apply gets the integer 1988 for an ascending field with nulls first. It returns 1988.
        assertEquals(1988, TupleOrdering.apply(1988, SortDirection.ASC, NullPosition.FIRST));
    }

    @Test
    void shouldReverseOrderOfValuesThatDifferAtAByte() {
        // Behavior: Applies DESC to 61, 61 00, 61 00 00 and 61 01. The last one is the largest of the four,
        // and its result sorts before the other three results.
        byte[] a = (byte[]) TupleOrdering.apply(new byte[]{0x61}, SortDirection.DESC, NullPosition.LAST);
        byte[] b = (byte[]) TupleOrdering.apply(new byte[]{0x61, 0x00}, SortDirection.DESC, NullPosition.LAST);
        byte[] c = (byte[]) TupleOrdering.apply(new byte[]{0x61, 0x00, 0x00}, SortDirection.DESC, NullPosition.LAST);
        byte[] d = (byte[]) TupleOrdering.apply(new byte[]{0x61, 0x01}, SortDirection.DESC, NullPosition.LAST);

        assertTrue(ByteArrayUtil.compareUnsigned(d, c) < 0);
        assertTrue(ByteArrayUtil.compareUnsigned(d, b) < 0);
        assertTrue(ByteArrayUtil.compareUnsigned(d, a) < 0);
    }

    @Test
    void shouldReverseOrderOfValuesThatExtendEachOtherWithZeroBytes() {
        // Behavior: Applies DESC to 61, 61 00 and 61 00 00, where each value is the previous one plus a 00 byte.
        // The results sort with the longest value first: 61 00 00, 61 00, 61.
        byte[] a = (byte[]) TupleOrdering.apply(new byte[]{0x61}, SortDirection.DESC, NullPosition.LAST);
        byte[] b = (byte[]) TupleOrdering.apply(new byte[]{0x61, 0x00}, SortDirection.DESC, NullPosition.LAST);
        byte[] c = (byte[]) TupleOrdering.apply(new byte[]{0x61, 0x00, 0x00}, SortDirection.DESC, NullPosition.LAST);

        assertTrue(ByteArrayUtil.compareUnsigned(c, b) < 0);
        assertTrue(ByteArrayUtil.compareUnsigned(b, a) < 0);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("indexTypeTestData")
    void shouldReverseOrderAndRevertForEachIndexType(BsonType bsonType, Object smaller, Object larger) {
        // Behavior: For each supported index type, applies DESC to a smaller and a larger value. The result of
        // the larger value sorts before the result of the smaller one. Reverting each result with DESC and
        // unpacking it as a tuple gives the original value.
        byte[] smallerApplied = (byte[]) TupleOrdering.apply(smaller, SortDirection.DESC, NullPosition.LAST);
        byte[] largerApplied = (byte[]) TupleOrdering.apply(larger, SortDirection.DESC, NullPosition.LAST);

        assertTrue(
                ByteArrayUtil.compareUnsigned(largerApplied, smallerApplied) < 0,
                "Larger value should sort first for " + bsonType
        );

        byte[] smallerReverted = TupleOrdering.revert(smallerApplied, SortDirection.DESC, NullPosition.LAST);
        byte[] largerReverted = TupleOrdering.revert(largerApplied, SortDirection.DESC, NullPosition.LAST);

        assertEquals(Tuple.from(smaller), Tuple.fromBytes(smallerReverted));
        assertEquals(Tuple.from(larger), Tuple.fromBytes(largerReverted));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("indexTypeTestData")
    void shouldKeepOrderAndRevertForEachIndexType(BsonType bsonType, Object smaller, Object larger) {
        // Behavior: For each supported index type, applies ASC with nulls last to a smaller and a larger value.
        // The result of the smaller value sorts before the result of the larger one. Reverting each result with
        // the same options and unpacking it as a tuple gives the original value.
        byte[] smallerApplied = (byte[]) TupleOrdering.apply(smaller, SortDirection.ASC, NullPosition.LAST);
        byte[] largerApplied = (byte[]) TupleOrdering.apply(larger, SortDirection.ASC, NullPosition.LAST);

        assertTrue(
                ByteArrayUtil.compareUnsigned(smallerApplied, largerApplied) < 0,
                "Smaller value should sort first for " + bsonType
        );

        byte[] smallerReverted = TupleOrdering.revert(smallerApplied, SortDirection.ASC, NullPosition.LAST);
        byte[] largerReverted = TupleOrdering.revert(largerApplied, SortDirection.ASC, NullPosition.LAST);

        assertEquals(Tuple.from(smaller), Tuple.fromBytes(smallerReverted));
        assertEquals(Tuple.from(larger), Tuple.fromBytes(largerReverted));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("indexTypeTestData")
    void shouldSortNullAfterEveryIndexTypeWhenNullsLast(BsonType ignored, Object smaller, Object larger) {
        // Behavior: For an ascending and a descending field with nulls last, apply gets a null, then the smaller
        // and the larger value of each supported index type. An index entry key packs each result as a tuple
        // element. In both directions, the packed null sorts after both packed values.
        for (SortDirection direction : SortDirection.values()) {
            byte[] packedNull = packAsKeyElement(null, direction, NullPosition.LAST);

            assertTrue(ByteArrayUtil.compareUnsigned(
                    packedNull, packAsKeyElement(smaller, direction, NullPosition.LAST)) > 0);
            assertTrue(ByteArrayUtil.compareUnsigned(
                    packedNull, packAsKeyElement(larger, direction, NullPosition.LAST)) > 0);
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("indexTypeTestData")
    void shouldSortNullBeforeEveryIndexTypeWhenNullsFirst(BsonType ignored, Object smaller, Object larger) {
        // Behavior: For an ascending and a descending field with nulls first, apply gets a null, then the
        // smaller and the larger value of each supported index type. An index entry key packs each result as a
        // tuple element. In both directions, the packed null sorts before both packed values.
        for (SortDirection direction : SortDirection.values()) {
            byte[] packedNull = packAsKeyElement(null, direction, NullPosition.FIRST);

            assertTrue(ByteArrayUtil.compareUnsigned(
                    packedNull, packAsKeyElement(smaller, direction, NullPosition.FIRST)) < 0);
            assertTrue(ByteArrayUtil.compareUnsigned(
                    packedNull, packAsKeyElement(larger, direction, NullPosition.FIRST)) < 0);
        }
    }

    @Test
    void shouldRevertNullToPackedNull() {
        // Behavior: apply gets a null for ASC with nulls last, DESC with nulls first and DESC with nulls last.
        // revert with the same options returns the packed null 00 every time.
        assertArrayEquals(NULL, revertAppliedNull(SortDirection.ASC, NullPosition.LAST));
        assertArrayEquals(NULL, revertAppliedNull(SortDirection.DESC, NullPosition.FIRST));
        assertArrayEquals(NULL, revertAppliedNull(SortDirection.DESC, NullPosition.LAST));
    }

    @Test
    void shouldKeepNullAtDefaultPosition() {
        // Behavior: apply gets a null that already sits where the field wants it. It returns null for an
        // ascending field with nulls first, and FF FF for a descending field with nulls last.
        assertNull(TupleOrdering.apply(null, SortDirection.ASC, NullPosition.FIRST));
        assertArrayEquals(
                new byte[]{(byte) 0xFF, (byte) 0xFF},
                (byte[]) TupleOrdering.apply(null, SortDirection.DESC, NullPosition.LAST)
        );
    }

    @Test
    void shouldKeepNonNullValue() {
        // Behavior: The string "kronotop" is not null, so the null position does not change its bytes. For an
        // ascending field with nulls last, apply returns the packed string. For a descending field, apply
        // returns the same bytes with nulls first and with nulls last. revert turns each result into the packed
        // string.
        byte[] packed = Tuple.from("kronotop").pack();
        byte[] ascNullsLast = (byte[]) TupleOrdering.apply("kronotop", SortDirection.ASC, NullPosition.LAST);
        byte[] descNullsFirst = (byte[]) TupleOrdering.apply("kronotop", SortDirection.DESC, NullPosition.FIRST);
        byte[] descNullsLast = (byte[]) TupleOrdering.apply("kronotop", SortDirection.DESC, NullPosition.LAST);

        assertArrayEquals(packed, ascNullsLast);
        assertArrayEquals(descNullsFirst, descNullsLast);
        assertArrayEquals(packed, TupleOrdering.revert(ascNullsLast, SortDirection.ASC, NullPosition.LAST));
        assertArrayEquals(packed, TupleOrdering.revert(descNullsFirst, SortDirection.DESC, NullPosition.FIRST));
        assertArrayEquals(packed, TupleOrdering.revert(descNullsLast, SortDirection.DESC, NullPosition.LAST));
    }

    @Test
    void shouldReturnNullWhenRevertedValueIsNull() {
        // Behavior: revert gets a null for an ascending field with nulls last and returns null.
        assertNull(TupleOrdering.revert(null, SortDirection.ASC, NullPosition.LAST));
    }

    private static byte[] packAsKeyElement(Object value, SortDirection direction, NullPosition nullPosition) {
        return Tuple.from(TupleOrdering.apply(value, direction, nullPosition)).pack();
    }

    private static byte[] revertAppliedNull(SortDirection direction, NullPosition nullPosition) {
        byte[] applied = (byte[]) TupleOrdering.apply(null, direction, nullPosition);
        return TupleOrdering.revert(applied, direction, nullPosition);
    }
}
