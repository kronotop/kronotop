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

import com.apple.foundationdb.MutationType;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.Versionstamp;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.kronotop.Context;
import com.kronotop.volume.changelog.ChangeLog;

import javax.annotation.Nonnull;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Standalone facade for Volume metadata operations on non-owner cluster members.
 * Performs all FoundationDB operations without requiring a local Volume instance.
 */
public class VolumeFacade {
    private static final byte[] INCREASE_BY_ONE_DELTA = new byte[]{1, 0, 0, 0};

    private final Context context;
    private final LoadingCache<SegmentKey, SegmentMetadata> segments = CacheBuilder.newBuilder()
            .expireAfterAccess(10, TimeUnit.MINUTES)
            .build(CacheLoader.from(key -> new SegmentMetadata(new VolumeSubspace(key.subspace()), key.segmentId())));

    public VolumeFacade(Context context) {
        this.context = context;
    }

    static void deleteEntry(
            VolumeSession session,
            VolumeSubspace subspace,
            ChangeLog changeLog,
            SegmentMetadata segmentMetadata,
            Versionstamp key,
            EntryMetadata metadata
    ) {
        Objects.requireNonNull(key);
        Transaction tr = session.transaction();
        tr.clear(subspace.packEntryMetadataKey(metadata.encode()));
        segmentMetadata.decreaseCardinalityByOne(session);
        segmentMetadata.increaseUsedBytes(session, -metadata.length());

        Integer uncommittedUserVersion = session.getUncommittedEntry(metadata);
        if (uncommittedUserVersion != null) {
            // The entry was appended in this transaction. Its key stays incomplete until the commit and
            // cannot be cleared, so a tombstone replaces its value.
            int userVersion = uncommittedUserVersion;
            tr.mutate(
                    MutationType.SET_VERSIONSTAMPED_KEY,
                    subspace.packEntryKeyWithVersionstamp(session.prefix(), userVersion),
                    EntryMetadata.TOMBSTONE
            );
            // The tombstone subspace records the same prefix and versionstamp, so the tombstone can be found
            // later without scanning the entries.
            tr.mutate(
                    MutationType.SET_VERSIONSTAMPED_KEY,
                    subspace.packTombstoneKeyWithVersionstamp(session.prefix(), userVersion),
                    VolumeMetadataUtil.NULL_BYTES
            );
            changeLog.deleteOperation(tr, metadata, session.prefix(), userVersion);
            session.removeUncommittedEntry(userVersion);
            return;
        }

        tr.clear(subspace.packEntryKey(session.prefix(), key));
        changeLog.deleteOperation(tr, metadata, session.prefix(), key);
    }

    public void deleteByRef(
            @Nonnull VolumeSubspace subspace,
            @Nonnull VolumeSession session,
            @Nonnull VolumeEntryRef... entryRefs
    ) {
        if (entryRefs.length == 0) {
            throw new IllegalArgumentException("Empty entries array");
        }
        Transaction tr = session.transaction();
        ChangeLog changeLog = new ChangeLog(context, subspace.getDirectorySubspace());

        for (VolumeEntryRef entryRef : entryRefs) {
            SegmentKey segmentKey = new SegmentKey(subspace.getDirectorySubspace(), entryRef.metadata().segmentId());
            deleteEntry(session, subspace, changeLog, segments.getUnchecked(segmentKey), entryRef.key(), entryRef.metadata());
        }

        byte[] mutationTriggerKey = VolumeUtil.computeMutationTriggerKey(subspace.getDirectorySubspace());
        tr.mutate(MutationType.ADD, mutationTriggerKey, INCREASE_BY_ONE_DELTA);
    }

    private record SegmentKey(DirectorySubspace subspace, long segmentId) {
    }
}
