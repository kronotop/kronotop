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

import com.apple.foundationdb.tuple.Tuple;
import com.kronotop.bucket.Collation;
import com.kronotop.bucket.CollatorCache;
import org.bson.types.ObjectId;

/**
 * Converts a field value to the form stored in an index key and back. Index writes, uniqueness
 * checks and scans all use this class, so they always encode the same way.
 */
public class IndexValueCodec {

    /**
     * Returns the value as it is stored in an index key. An ObjectId becomes its bytes, a String
     * becomes its collation key when a collation is given, and the result is ordered by the sort
     * direction and null position of the index field.
     *
     * @param value         the field value, may be {@code null}
     * @param direction     the sort direction of the index field
     * @param nullPosition  the null position of the index field
     * @param collation     the index collation, or {@code null} if the index has none
     * @param collatorCache the collator cache that builds collation keys
     * @return the encoded index value
     */
    public static Object encode(Object value,
                                SortDirection direction,
                                NullPosition nullPosition,
                                Collation collation,
                                CollatorCache collatorCache) {
        if (value instanceof ObjectId objectIdValue) {
            value = objectIdValue.toByteArray();
        }
        value = IndexMaintainer.applyCollation(value, collation, collatorCache);
        return TupleOrdering.apply(value, direction, nullPosition);
    }

    /**
     * Returns a value read from an index key as it was before encode ordered it. An ObjectId
     * stays as bytes and a String with a collation stays as its collation key.
     *
     * @param value        the value read from an index key
     * @param direction    the sort direction of the index field
     * @param nullPosition the null position of the index field
     * @return the value before ordering was applied
     */
    public static Object decode(Object value, SortDirection direction, NullPosition nullPosition) {
        if (TupleOrdering.keepsValue(direction, nullPosition)) {
            return value;
        }
        byte[] packed = TupleOrdering.revert((byte[]) value, direction, nullPosition);
        return Tuple.fromBytes(packed).get(0);
    }
}
