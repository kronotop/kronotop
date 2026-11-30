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

import com.apple.foundationdb.tuple.Tuple;

import java.util.Arrays;

/**
 * Encodes an index value so that it sorts in the field's direction, with nulls first or last.
 * ASC with nulls first is the order of a packed tuple, so apply returns that value as given.
 * Example with the values 1, 2, 3 and null:
 * <pre>
 * Direction  Null position  Key order      apply(null)
 * ASC        FIRST          null, 1, 2, 3  null
 * ASC        LAST           1, 2, 3, null  FE
 * DESC       FIRST          null, 3, 2, 1  01 FF
 * DESC       LAST           3, 2, 1, null  FF FF
 * </pre>
 */
public class TupleOrdering {
    // Greater than every tuple type code, so a null encoded as this byte sorts after every value.
    private static final byte[] GREATEST_NULL = new byte[]{(byte) 0xFE};
    private static final byte[] NULL = new byte[]{0x00};

    private static boolean isNullGreatest(SortDirection direction, NullPosition nullPosition) {
        if (direction == SortDirection.ASC) {
            return nullPosition == NullPosition.LAST;
        }
        return nullPosition == NullPosition.FIRST;
    }

    /**
     * Returns whether apply leaves a value unchanged for the given ordering. This is true for ASC
     * with nulls first, which is the order of a packed tuple, and when no ordering is given.
     */
    static boolean keepsValue(SortDirection direction, NullPosition nullPosition) {
        if (direction == null || nullPosition == null) {
            return true;
        }
        return direction == SortDirection.ASC && nullPosition == NullPosition.FIRST;
    }

    public static Object apply(Object value, SortDirection direction, NullPosition nullPosition) {
        if (keepsValue(direction, nullPosition)) {
            return value;
        }

        byte[] packed = value == null && isNullGreatest(direction, nullPosition)
                ? GREATEST_NULL
                : Tuple.from(value).pack();
        if (direction == SortDirection.ASC) {
            return packed;
        }
        // The direction is DESC, reverse the value.
        byte[] out = new byte[packed.length + 1];
        for (int i = 0; i < packed.length; i++) {
            out[i] = (byte) (packed[i] ^ 0xFF);
        }
        out[packed.length] = (byte) 0xFF;
        return out;
    }

    public static byte[] revert(byte[] data, SortDirection direction, NullPosition nullPosition) {
        if (data == null) {
            return null;
        }

        byte[] packed = data;
        if (direction == SortDirection.DESC) {
            // Revert the applied direction logic.
            packed = new byte[data.length - 1];
            for (int i = 0; i < packed.length; i++) {
                packed[i] = (byte) (data[i] ^ 0xFF);
            }
        }

        if (isNullGreatest(direction, nullPosition) && Arrays.equals(packed, GREATEST_NULL)) {
            return NULL;
        }
        return packed;
    }
}
