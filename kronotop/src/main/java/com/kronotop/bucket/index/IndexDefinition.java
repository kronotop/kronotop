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

/**
 * An index definition in a Kronotop bucket.
 * Implemented by the single-field, compound, and vector index types.
 */
public sealed interface IndexDefinition permits SingleFieldIndexDefinition, CompoundIndexDefinition, VectorIndexDefinition {
    long id();

    String name();

    IndexStatus status();

    IndexDefinition updateStatus(IndexStatus status);

    default boolean unique() {
        return false;
    }

    default Collation collation() {
        return null;
    }

    default SortDirection sortDirection() {
        return null;
    }

    default NullPosition nullPosition() {
        return null;
    }
}
