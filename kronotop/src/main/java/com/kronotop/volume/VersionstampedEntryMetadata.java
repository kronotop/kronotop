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

import com.apple.foundationdb.tuple.Versionstamp;

import javax.annotation.Nullable;

/**
 * Holds the metadata of a Volume entry together with the versionstamp that addresses it.
 * Callers that already have both pass them together and skip an extra FoundationDB lookup.
 *
 * @param key      the versionstamp that addresses the entry, may be {@code null}
 * @param metadata the metadata of the entry
 */
public record VersionstampedEntryMetadata(@Nullable Versionstamp key, EntryMetadata metadata) {
}
