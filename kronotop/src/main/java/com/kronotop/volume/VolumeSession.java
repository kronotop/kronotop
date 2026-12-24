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

import com.apple.foundationdb.Transaction;
import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.util.HashMap;
import java.util.Map;
import java.util.function.IntSupplier;

/**
 * Holds the context of {@link Volume} operations in one transaction: the FoundationDB transaction, the
 * {@link Prefix} that scopes the entries and the user versions that order the entries written in that
 * transaction. It also keeps the uncommitted entries of the transaction with their user versions. A session
 * without a transaction is read-only. The caller commits the transaction. This class is not thread-safe.
 */
public class VolumeSession {
    private final UserVersion userVersion = new UserVersion();
    private final Transaction transaction;
    private final Prefix prefix;
    private final IntSupplier userVersionSupplier;
    private final Map<VolumeEntryId, Integer> uncommittedUserVersions = new HashMap<>();
    private final Int2ObjectOpenHashMap<EntryMetadata> uncommittedEntries = new Int2ObjectOpenHashMap<>();

    /**
     * Creates a read-only session.
     *
     * @param prefix the prefix that scopes the entries
     */
    public VolumeSession(@Nonnull Prefix prefix) {
        this.prefix = prefix;
        this.transaction = null;
        this.userVersionSupplier = null;
    }

    /**
     * Creates a transactional session with its own user version counter.
     *
     * @param tr     the transaction that the volume operations run in
     * @param prefix the prefix that scopes the entries
     */
    public VolumeSession(@Nonnull Transaction tr, @Nonnull Prefix prefix) {
        this.transaction = tr;
        this.prefix = prefix;
        this.userVersionSupplier = null;
    }

    /**
     * Creates a transactional session that takes user versions from a shared supplier, for several requests
     * that write in the same transaction.
     *
     * @param tr                  the transaction that the volume operations run in
     * @param prefix              the prefix that scopes the entries
     * @param userVersionSupplier the supplier of user versions that the requests share
     */
    public VolumeSession(@Nonnull Transaction tr, @Nonnull Prefix prefix, @Nonnull IntSupplier userVersionSupplier) {
        this.transaction = tr;
        this.prefix = prefix;
        this.userVersionSupplier = userVersionSupplier;
    }

    public Prefix prefix() {
        return prefix;
    }

    /**
     * Returns the transaction, or null for a read-only session.
     */
    public Transaction transaction() {
        return transaction;
    }

    /**
     * Returns the next user version for an entry.
     *
     * @return the user version
     * @throws TooManyEntriesException if the internal counter passes 65535
     */
    protected int getAndIncrementUserVersion() {
        if (userVersionSupplier != null) {
            return userVersionSupplier.getAsInt();
        }
        return userVersion.getAndIncrement();
    }

    private static VolumeEntryId idOf(EntryMetadata metadata) {
        return new VolumeEntryId(metadata.segmentId(), metadata.position());
    }

    /**
     * Records an entry appended in this session together with its user version.
     *
     * @param metadata    the metadata of the appended entry
     * @param userVersion the user version given to the entry
     * @throws IllegalStateException if the entry or the user version is already set
     */
    public void setUncommittedEntry(@Nonnull EntryMetadata metadata, int userVersion) {
        if (uncommittedEntries.containsKey(userVersion) || uncommittedUserVersions.putIfAbsent(idOf(metadata), userVersion) != null) {
            throw new IllegalStateException("Uncommitted entry is already set");
        }
        uncommittedEntries.put(userVersion, metadata);
    }

    /**
     * Points the user version of an uncommitted entry at new metadata, after the entry is updated in this
     * session.
     *
     * @param metadata    the new metadata of the entry
     * @param userVersion the user version given to the entry
     * @throws IllegalStateException if the user version is not set
     */
    public void replaceUncommittedEntry(@Nonnull EntryMetadata metadata, int userVersion) {
        EntryMetadata previous = uncommittedEntries.get(userVersion);
        if (previous == null) {
            throw new IllegalStateException("Uncommitted entry is not set");
        }
        uncommittedUserVersions.remove(idOf(previous));
        uncommittedUserVersions.put(idOf(metadata), userVersion);
        uncommittedEntries.put(userVersion, metadata);
    }

    /**
     * Removes an uncommitted entry, after the entry is deleted in this session.
     *
     * @param userVersion the user version given to the entry
     * @throws IllegalStateException if the user version is not set
     */
    public void removeUncommittedEntry(int userVersion) {
        EntryMetadata previous = uncommittedEntries.remove(userVersion);
        if (previous == null) {
            throw new IllegalStateException("Uncommitted entry is not set");
        }
        uncommittedUserVersions.remove(idOf(previous));
    }

    /**
     * Returns the user version of an entry appended in this session, or null if the entry is not set.
     */
    public @Nullable Integer getUncommittedEntry(@Nonnull EntryMetadata metadata) {
        if (uncommittedUserVersions.isEmpty()) {
            return null;
        }
        return uncommittedUserVersions.get(idOf(metadata));
    }

    /**
     * Returns the current metadata of an entry appended in this session, or null if the user version is not set.
     */
    public @Nullable EntryMetadata getUncommittedEntryMetadata(int userVersion) {
        return uncommittedEntries.get(userVersion);
    }
}
