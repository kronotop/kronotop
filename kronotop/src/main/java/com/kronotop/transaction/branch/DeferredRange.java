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

package com.kronotop.transaction.branch;

import com.apple.foundationdb.async.AsyncIterable;
import com.apple.foundationdb.async.AsyncIterator;
import org.jspecify.annotations.NonNull;

import java.util.List;
import java.util.concurrent.CompletableFuture;

// A range whose bounds are still being read.
final class DeferredRange<T> implements AsyncIterable<T> {
    private final CompletableFuture<AsyncIterable<T>> range;

    DeferredRange(CompletableFuture<AsyncIterable<T>> range) {
        this.range = range;
    }

    @Override
    public @NonNull AsyncIterator<T> iterator() {
        return new DeferredIterator<>(range.thenApply(AsyncIterable::iterator));
    }

    @Override
    public CompletableFuture<List<T>> asList() {
        return range.thenCompose(AsyncIterable::asList);
    }

    private record DeferredIterator<T>(CompletableFuture<AsyncIterator<T>> iterator) implements AsyncIterator<T> {
        @Override
        public CompletableFuture<Boolean> onHasNext() {
            return iterator.thenCompose(AsyncIterator::onHasNext);
        }

        @Override
        public boolean hasNext() {
            return onHasNext().join();
        }

        @Override
        public T next() {
            return iterator.join().next();
        }

        @Override
        public void cancel() {
            iterator.thenAccept(AsyncIterator::cancel);
        }
    }
}
