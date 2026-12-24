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

import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;

public class AppendResult {
    private final CompletableFuture<byte[]> future;
    private final AppendedEntry[] appendedEntries;
    private final VolumeSession session;
    private final BiConsumer<Versionstamp, EntryMetadata> cacheUpdater;
    private volatile boolean calledOnce = false;

    AppendResult(CompletableFuture<byte[]> future, AppendedEntry[] appendedEntries, VolumeSession session, BiConsumer<Versionstamp, EntryMetadata> cacheUpdater) {
        this.future = future;
        this.appendedEntries = appendedEntries;
        this.session = session;
        this.cacheUpdater = cacheUpdater;
    }

    public synchronized Versionstamp[] getVersionstampedKeys() {
        if (calledOnce) {
            throw new IllegalStateException("This method was called before once");
        }
        byte[] trVersion = future.join();
        calledOnce = true;
        Versionstamp[] versionstampedKeys = new Versionstamp[appendedEntries.length];
        for (AppendedEntry appendedEntry : appendedEntries) {
            Versionstamp versionstampedKey = Versionstamp.complete(trVersion, appendedEntry.userVersion());
            // The session holds the latest metadata, which differs from the appended one if the entry
            // was updated in the same transaction. It holds none if the entry was deleted there.
            EntryMetadata metadata = session.getUncommittedEntryMetadata(appendedEntry.userVersion());
            if (metadata != null) {
                cacheUpdater.accept(versionstampedKey, metadata);
            }
            versionstampedKeys[appendedEntry.index()] = versionstampedKey;
        }
        return versionstampedKeys;
    }

    /**
     * Updates the entry metadata cache by invoking the {@code getVersionstampedKeys} method.
     * <p>
     * This method ensures that the metadata cache is refreshed by processing all {@code EntryMetadata}
     * objects with their corresponding version-stamped keys. The version-stamped keys are generated
     * and linked with the provided callback by leveraging the implementation of {@code getVersionstampedKeys}.
     * <p>
     * Note:
     * - The {@code getVersionstampedKeys} method is synchronized and can only be called once. Calling it more than once
     * will result in an {@code IllegalStateException}.
     * - The internal processing relies on the completion of the associated {@code future}.
     * <p>
     * This method is typically used to synchronize the latest version-stamped keys with the provided cache
     * update mechanism.
     */
    public void updateEntryMetadataCache() {
        getVersionstampedKeys();
    }

    public AppendedEntry[] getAppendedEntries() {
        return appendedEntries;
    }
}
