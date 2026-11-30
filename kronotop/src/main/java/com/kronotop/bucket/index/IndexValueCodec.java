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

import com.kronotop.bucket.Collation;
import com.kronotop.bucket.CollatorCache;
import org.bson.types.ObjectId;


public class IndexValueCodec {

    private static Object applyCollation(
            Object value,
            Collation collation,
            CollatorCache collatorCache
    ) {
        if (value instanceof ObjectId objectIdValue) {
            value = objectIdValue.toByteArray();
        }
        return IndexMaintainer.applyCollation(value, collation, collatorCache);
    }

    public static Object encode(IndexDefinition definition, Object value) {
        return TupleOrdering.apply(value, definition.sortDirection(), definition.nullPosition());
    }

    public static Object encode(IndexDefinition definition,
                                Object value,
                                Collation collation,
                                CollatorCache collatorCache) {
        value = applyCollation(value, collation, collatorCache);
        return TupleOrdering.apply(value, definition.sortDirection(), definition.nullPosition());
    }

    public static Object decode(SortDirection direction,
                                NullPosition nullPosition,
                                Object value) {
        if (value instanceof byte[] data) {
            return TupleOrdering.revert(data, direction, nullPosition);
        }
        return value;
    }
}
