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

package com.kronotop.commands;

import io.lettuce.core.protocol.CommandArgs;

import java.util.ArrayList;
import java.util.List;

public class BucketQueryArgs {
    private int limit;
    private int batch;
    private final List<String> sortFields = new ArrayList<>();
    private final List<String> sortDirections = new ArrayList<>();
    private String resultSortBy;
    private String resultSortDirection;
    private String projection;
    private String collation;
    private String namespace;
    private boolean close;

    public BucketQueryArgs limit(int limit) {
        this.limit = limit;
        return this;
    }

    public BucketQueryArgs batch(int batch) {
        this.batch = batch;
        return this;
    }

    public BucketQueryArgs sortBy(String field, String direction) {
        sortFields.add(field);
        sortDirections.add(direction);
        return this;
    }

    public BucketQueryArgs resultSort(String field, String direction) {
        this.resultSortBy = field;
        this.resultSortDirection = direction;
        return this;
    }

    public BucketQueryArgs projection(String projection) {
        this.projection = projection;
        return this;
    }

    public BucketQueryArgs collation(String collation) {
        this.collation = collation;
        return this;
    }

    public BucketQueryArgs namespace(String namespace) {
        this.namespace = namespace;
        return this;
    }

    public BucketQueryArgs close() {
        this.close = true;
        return this;
    }

    public <K, V> void build(CommandArgs<K, V> args) {
        if (limit > 0) {
            args.add("LIMIT");
            args.add(limit);
        }

        if (batch > 0) {
            args.add("BATCH");
            args.add(batch);
        }

        if (!sortFields.isEmpty()) {
            args.add("SORTBY");
            int last = sortFields.size() - 1;
            for (int i = 0; i <= last; i++) {
                args.add(sortFields.get(i));
                // A comma after a direction means another field follows.
                args.add(i < last ? sortDirections.get(i) + "," : sortDirections.get(i));
            }
        }

        if (resultSortBy != null) {
            args.add("RESULTSORT");
            args.add(resultSortBy);
            args.add(resultSortDirection);
        }

        if (projection != null) {
            args.add("PROJECTION");
            args.add(projection);
        }

        if (collation != null) {
            args.add("COLLATION");
            args.add(collation);
        }

        if (namespace != null) {
            args.add("NAMESPACE");
            args.add(namespace);
        }

        if (close) {
            args.add("CLOSE");
        }
    }

    public static class Builder {
        private Builder() {
        }

        public static BucketQueryArgs limit(int limit) {
            return new BucketQueryArgs().limit(limit);
        }

        public static BucketQueryArgs batch(int batch) {
            return new BucketQueryArgs().batch(batch);
        }

        public static BucketQueryArgs sortBy(String field, String direction) {
            return new BucketQueryArgs().sortBy(field, direction);
        }

        public static BucketQueryArgs projection(String projection) {
            return new BucketQueryArgs().projection(projection);
        }

        public static BucketQueryArgs collation(String collation) {
            return new BucketQueryArgs().collation(collation);
        }

        public static BucketQueryArgs namespace(String namespace) {
            return new BucketQueryArgs().namespace(namespace);
        }

        public static BucketQueryArgs close() {
            return new BucketQueryArgs().close();
        }
    }
}