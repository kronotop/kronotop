/*
 * Copyright (c) 2023-2026 Burak Sezer
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.kronotop.volume;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class VolumeSessionTest {
    private final Prefix prefix = new Prefix("users");
    private final EntryMetadata metadata = new EntryMetadata(1, prefix.asBytes(), 128, 10, 1);

    @Test
    void shouldReturnUserVersionOfUncommittedEntry() {
        // Behavior: An entry is set with a user version. Reading the same entry returns that user version.
        VolumeSession session = new VolumeSession(prefix);

        session.setUncommittedEntry(metadata, 7);

        assertEquals(7, session.getUncommittedEntry(metadata));
    }

    @Test
    void shouldReturnMetadataOfUncommittedEntry() {
        // Behavior: An entry is set with a user version. Reading that user version returns the entry's metadata.
        VolumeSession session = new VolumeSession(prefix);

        session.setUncommittedEntry(metadata, 7);

        assertSame(metadata, session.getUncommittedEntryMetadata(7));
    }

    @Test
    void shouldRejectSettingUncommittedEntryTwice() {
        // Behavior: An entry is set once. Setting the same entry again fails and the first user version stays.
        VolumeSession session = new VolumeSession(prefix);
        session.setUncommittedEntry(metadata, 7);

        assertThrows(IllegalStateException.class, () -> session.setUncommittedEntry(metadata, 8));
        assertEquals(7, session.getUncommittedEntry(metadata));
        assertNull(session.getUncommittedEntryMetadata(8));
    }

    @Test
    void shouldReplaceMetadataOfUncommittedEntry() {
        // Behavior: An entry is set, then replaced with new metadata. The user version now belongs to the new
        // metadata and the old metadata is no longer set.
        VolumeSession session = new VolumeSession(prefix);
        EntryMetadata newMetadata = new EntryMetadata(1, prefix.asBytes(), 256, 10, 1);
        session.setUncommittedEntry(metadata, 7);

        session.replaceUncommittedEntry(newMetadata, 7);

        assertSame(newMetadata, session.getUncommittedEntryMetadata(7));
        assertEquals(7, session.getUncommittedEntry(newMetadata));
        assertNull(session.getUncommittedEntry(metadata));
    }

    @Test
    void shouldRejectReplacingUnsetUncommittedEntry() {
        // Behavior: No entry is set. Replacing the metadata of a user version fails.
        VolumeSession session = new VolumeSession(prefix);

        assertThrows(IllegalStateException.class, () -> session.replaceUncommittedEntry(metadata, 7));
    }

    @Test
    void shouldRemoveUncommittedEntry() {
        // Behavior: An entry is set, then removed. Neither the entry nor its user version is set anymore.
        VolumeSession session = new VolumeSession(prefix);
        session.setUncommittedEntry(metadata, 7);

        session.removeUncommittedEntry(7);

        assertNull(session.getUncommittedEntry(metadata));
        assertNull(session.getUncommittedEntryMetadata(7));
    }

    @Test
    void shouldRejectRemovingUnsetUncommittedEntry() {
        // Behavior: No entry is set. Removing a user version fails.
        VolumeSession session = new VolumeSession(prefix);

        assertThrows(IllegalStateException.class, () -> session.removeUncommittedEntry(7));
    }
}
