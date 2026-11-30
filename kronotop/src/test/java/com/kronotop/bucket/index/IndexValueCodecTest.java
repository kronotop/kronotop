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

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

class IndexValueCodecTest {

    @Test
    void shouldDecodeToOriginalValueWhenIndexIsDesc() {
        // Behavior: A value encoded for a DESC field is stored as bytes, and decode returns the
        // original value.
        Object encoded = IndexValueCodec.encode(829L, SortDirection.DESC, NullPosition.LAST, null, null);

        assertEquals(byte[].class, encoded.getClass());
        assertEquals(829L, IndexValueCodec.decode(encoded, SortDirection.DESC, NullPosition.LAST));
    }

    @Test
    void shouldReturnValueUnchangedWhenAscAndNullsFirst() {
        // Behavior: For an ASC field with nulls first, encode and decode return the given value
        // unchanged, including a byte array.
        byte[] bytes = new byte[]{1, 2, 3};

        assertEquals(829L, IndexValueCodec.encode(829L, SortDirection.ASC, NullPosition.FIRST, null, null));
        assertEquals(829L, IndexValueCodec.decode(829L, SortDirection.ASC, NullPosition.FIRST));
        assertSame(bytes, IndexValueCodec.encode(bytes, SortDirection.ASC, NullPosition.FIRST, null, null));
        assertSame(bytes, IndexValueCodec.decode(bytes, SortDirection.ASC, NullPosition.FIRST));
    }

    @Test
    void shouldDecodeNullForEveryOrdering() {
        // Behavior: A null encoded with any sort direction and null position decodes back to null.
        for (SortDirection direction : SortDirection.values()) {
            for (NullPosition nullPosition : NullPosition.values()) {
                Object encoded = IndexValueCodec.encode(null, direction, nullPosition, null, null);
                assertNull(IndexValueCodec.decode(encoded, direction, nullPosition), direction + " " + nullPosition);
            }
        }
    }
}
