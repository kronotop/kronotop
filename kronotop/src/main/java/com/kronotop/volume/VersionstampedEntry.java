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

import com.apple.foundationdb.tuple.Versionstamp;

import java.nio.ByteBuffer;

/**
 * Holds the payload of a Volume entry together with the versionstamp that addresses it.
 * {@link VolumeEntry} also carries the entry metadata.
 *
 * @param key   the versionstamp that addresses the entry
 * @param entry the payload bytes as stored in the volume
 */
public record VersionstampedEntry(Versionstamp key, ByteBuffer entry) {
}
