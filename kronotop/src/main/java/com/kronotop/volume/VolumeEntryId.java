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

package com.kronotop.volume;

import com.google.common.io.BaseEncoding;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * Identifies an entry of a volume by the id of its segment and its position in that segment. A volume never
 * produces the same pair twice during its lifetime, so the id is unique within that volume.
 */
public class VolumeEntryId {
    public static final int LENGTH = 16;
    private final byte[] id;

    public VolumeEntryId(long segmentId, long position) {
        this.id = ByteBuffer.
                allocate(LENGTH).
                order(ByteOrder.LITTLE_ENDIAN).
                putLong(segmentId).
                putLong(position).
                array();
    }

    public VolumeEntryId(byte[] id) {
        this.id = id;
    }

    public byte[] asBytes() {
        return id;
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(id);
    }

    @Override
    public boolean equals(final Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        VolumeEntryId other = (VolumeEntryId) o;
        return Arrays.equals(id, other.id);
    }
}
