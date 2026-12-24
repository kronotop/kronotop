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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class VolumeSessionTest {

    @Test
    void shouldReturnUserVersionOfUncommittedEntry() {
        // Behavior: An entry is set with a user version. Reading the same entry returns that user version.
        VolumeSession session = new VolumeSession(new Prefix("users"));
        VolumeEntryId id = new VolumeEntryId(1, 128);

        session.setUncommittedEntry(id, 7);

        assertEquals(7, session.getUncommittedEntry(id));
    }

    @Test
    void shouldRejectSettingUncommittedEntryTwice() {
        // Behavior: An entry is set once. Setting the same entry again fails and the first user version stays.
        VolumeSession session = new VolumeSession(new Prefix("users"));
        VolumeEntryId id = new VolumeEntryId(1, 128);
        session.setUncommittedEntry(id, 7);

        assertThrows(IllegalStateException.class, () -> session.setUncommittedEntry(id, 8));
        assertEquals(7, session.getUncommittedEntry(id));
    }
}
