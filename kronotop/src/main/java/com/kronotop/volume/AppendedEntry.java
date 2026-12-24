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

/**
 * Describes an entry appended to a volume and the metadata written for it.
 *
 * @param id            the id of the entry, unique within the volume
 * @param index         the position of the entry in the appended batch
 * @param userVersion   the user version of the entry's versionstamp
 * @param metadata      the metadata of the entry
 * @param metadataBytes the encoded form of {@code metadata}
 */
public record AppendedEntry(VolumeEntryId id, int index, int userVersion, EntryMetadata metadata, byte[] metadataBytes) {
}
