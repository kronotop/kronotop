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

import javax.annotation.Nonnull;
import java.nio.ByteBuffer;

/**
 * Carries one update to a volume entry: the versionstamp that addresses the entry, its current
 * metadata and the new data. Callers that already have the key and metadata pass them together
 * and skip an extra FoundationDB lookup.
 *
 * @param key      the versionstamp that addresses the entry
 * @param metadata the metadata of the entry before the update
 * @param entry    the new data that replaces the entry
 */
public record VolumeEntryUpdate(@Nonnull Versionstamp key, @Nonnull EntryMetadata metadata, @Nonnull ByteBuffer entry) {
}
