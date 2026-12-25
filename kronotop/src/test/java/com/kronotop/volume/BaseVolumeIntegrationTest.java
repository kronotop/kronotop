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

import com.apple.foundationdb.KeyValue;
import com.apple.foundationdb.Range;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.directory.DirectorySubspace;
import com.apple.foundationdb.tuple.Tuple;
import com.apple.foundationdb.tuple.Versionstamp;
import com.kronotop.cluster.ShardUtil;
import com.kronotop.directory.KronotopDirectory;
import com.kronotop.directory.KronotopDirectoryNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import static com.kronotop.volume.Subspaces.TOMBSTONE_SUBSPACE;

public class BaseVolumeIntegrationTest extends BaseVolumeTest {
    protected final Prefix volumeTestPrefix = new Prefix("volume-test-prefix".getBytes());
    protected Volume volume;
    protected VolumeService service;
    protected DirectorySubspace subspace;

    void setupVolumeTestEnv() throws IOException {
        // Creating the global prefixes subspace is required for volume integration tests.
        KronotopDirectoryNode prefixes = KronotopDirectory.
                kronotop().
                cluster(context.getClusterName()).
                metadata().
                prefixes();
        try (Transaction tr = context.getTransactionManager().create()) {
            context.getDirectoryLayer().createOrOpen(tr, prefixes.toList()).join();
            tr.commit().join();
        }

        VolumeConfig volumeConfig = ShardUtil.newShardVolumeConfig(context, 1);
        subspace = volumeConfig.subspace();
        service = context.getService(VolumeService.NAME);
        volume = service.openVolume(volumeConfig);
    }

    // Returns the keys of the tombstone subspace, unpacked.
    protected List<Tuple> loadTombstones() {
        byte[] begin = volume.getConfig().subspace().pack(Tuple.from(TOMBSTONE_SUBSPACE));
        List<Tuple> result = new ArrayList<>();
        try (Transaction tr = context.getTransactionManager().create()) {
            for (KeyValue keyValue : tr.getRange(Range.startsWith(begin))) {
                result.add(volume.getConfig().subspace().unpack(keyValue.getKey()));
            }
        }
        return result;
    }

    // Appends the entries and deletes the first one in the same transaction, then returns the keys of all entries.
    protected Versionstamp[] appendAndDeleteFirstEntryInSameTransaction(ByteBuffer[] entries) throws IOException {
        AppendResult appendResult;
        DeleteResult deleteResult;
        try (Transaction tr = context.getTransactionManager().create()) {
            VolumeSession session = new VolumeSession(tr, volumeTestPrefix);
            appendResult = volume.append(session, entries);
            Versionstamp key = Versionstamp.incomplete(appendResult.getAppendedEntries()[0].userVersion());
            deleteResult = volume.delete(session, key);
            tr.commit().join();
        }
        Versionstamp[] keys = appendResult.getVersionstampedKeys();
        deleteResult.complete();
        return keys;
    }

    @BeforeEach
    public void setupIntegrationTest() {
        try {
            setupVolumeTestEnv();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @AfterEach
    public void tearDownIntegrationTest() {
        if (volume != null) {
            volume.close();
        }
    }
}