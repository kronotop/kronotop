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

package com.kronotop.transaction;

import com.apple.foundationdb.Transaction;
import com.kronotop.BaseHandlerTest;
import com.kronotop.server.Session;
import com.kronotop.volume.Prefix;
import com.kronotop.volume.VolumeSession;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;

class TransactionUtilTest extends BaseHandlerTest {

    @Test
    void shouldReturnSameVolumeSessionForSamePrefix() {
        // Behavior: Two lookups with the same transaction and prefix return the same volume session.
        Session session = Session.extractSessionFromChannel(channel);
        Prefix prefix = new Prefix("users");
        try (Transaction tr = instance.getContext().getFoundationDB().createTransaction()) {
            session.setTransaction(tr);

            VolumeSession first = TransactionUtil.getOrCreateVolumeSession(session, tr, prefix);
            VolumeSession second = TransactionUtil.getOrCreateVolumeSession(session, tr, prefix);

            assertSame(first, second);
            assertSame(tr, first.transaction());
            assertEquals(prefix, first.prefix());
        }
    }

    @Test
    void shouldReturnDifferentVolumeSessionsForDifferentPrefixes() {
        // Behavior: Two prefixes in the same transaction get separate volume sessions, each bound to its own prefix.
        Session session = Session.extractSessionFromChannel(channel);
        Prefix users = new Prefix("users");
        Prefix orders = new Prefix("orders");
        try (Transaction tr = instance.getContext().getFoundationDB().createTransaction()) {
            session.setTransaction(tr);

            VolumeSession usersVolumeSession = TransactionUtil.getOrCreateVolumeSession(session, tr, users);
            VolumeSession ordersVolumeSession = TransactionUtil.getOrCreateVolumeSession(session, tr, orders);

            assertNotSame(usersVolumeSession, ordersVolumeSession);
            assertEquals(users, usersVolumeSession.prefix());
            assertEquals(orders, ordersVolumeSession.prefix());
        }
    }

    @Test
    void shouldDropVolumeSessionsWhenTransactionIsCleanedUp() {
        // Behavior: A volume session is taken, then the transaction is cleaned up and a new one is set.
        // The same prefix now gets a new volume session bound to the new transaction.
        Session session = Session.extractSessionFromChannel(channel);
        Prefix prefix = new Prefix("users");

        VolumeSession first;
        try (Transaction tr = instance.getContext().getFoundationDB().createTransaction()) {
            session.setTransaction(tr);
            first = TransactionUtil.getOrCreateVolumeSession(session, tr, prefix);
            session.closeAndCleanupTransaction();
        }

        try (Transaction tr = instance.getContext().getFoundationDB().createTransaction()) {
            session.setTransaction(tr);
            VolumeSession second = TransactionUtil.getOrCreateVolumeSession(session, tr, prefix);

            assertNotSame(first, second);
            assertSame(tr, second.transaction());
        }
    }

    @Test
    void shouldCreateNewVolumeSessionForAnotherTransaction() {
        // Behavior: The session holds no transaction. Two transactions ask for the same prefix in turn,
        // and the second one gets a new volume session bound to itself.
        Session session = Session.extractSessionFromChannel(channel);
        Prefix prefix = new Prefix("users");

        VolumeSession first;
        try (Transaction tr = instance.getContext().getFoundationDB().createTransaction()) {
            first = TransactionUtil.getOrCreateVolumeSession(session, tr, prefix);
        }

        try (Transaction tr = instance.getContext().getFoundationDB().createTransaction()) {
            VolumeSession second = TransactionUtil.getOrCreateVolumeSession(session, tr, prefix);

            assertNotSame(first, second);
            assertSame(tr, second.transaction());
        }
    }
}
