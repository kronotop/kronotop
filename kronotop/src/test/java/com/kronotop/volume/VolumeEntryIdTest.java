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

package com.kronotop.volume;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

class VolumeEntryIdTest {
    @Test
    void shouldEncodeSegmentIdAndPosition() {
        // Behavior: An id built from a segment id and a position has the fixed id length. Its bytes hold the
        // segment id first and the position second, both in little-endian order.
        long segmentId = 11;
        long position = 1234;

        byte[] id = new VolumeEntryId(segmentId, position).asBytes();

        assertEquals(VolumeEntryId.LENGTH, id.length);
        ByteBuffer buffer = ByteBuffer.wrap(id).order(ByteOrder.LITTLE_ENDIAN);
        assertEquals(segmentId, buffer.getLong());
        assertEquals(position, buffer.getLong());
    }

    @Test
    void shouldReturnBytesItWasBuiltFrom() {
        // Behavior: An id built from the bytes of an existing id returns the same bytes.
        byte[] bytes = new VolumeEntryId(11, 1234).asBytes();

        VolumeEntryId id = new VolumeEntryId(bytes.clone());

        assertArrayEquals(bytes, id.asBytes());
    }
}
