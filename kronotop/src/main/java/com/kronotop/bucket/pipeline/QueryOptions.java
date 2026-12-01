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

package com.kronotop.bucket.pipeline;

import com.kronotop.bucket.Collation;
import com.kronotop.bucket.SortField;
import com.kronotop.bucket.index.SortDirection;

import java.util.ArrayList;
import java.util.List;


/**
 * Immutable options for query execution, built with {@link #builder()}.
 * Used with {@link QueryContext} to control batch size, sort ordering, and
 * update behavior.
 *
 * @see QueryContext
 */
public class QueryOptions {
    /**
     * The SORTBY fields in the given order, or an empty list when no sort is requested.
     */
    private final List<SortField> sortBy;

    /**
     * Maximum number of documents to return in total. Zero means unlimited.
     */
    private final int limit;

    /**
     * Maximum number of documents to return in a single batch.
     */
    private final int batch;

    /**
     * The field name to use for in-memory result sorting. Defaults to null (no result sort).
     */
    private final String resultSortField;

    /**
     * The sort direction for in-memory result sorting (ASC or DESC). Defaults to ASC.
     */
    private final SortDirection resultSortDirection;

    private final UpdateOptions update;

    private final Collation collation;

    private QueryOptions(Builder builder) {
        this.sortBy = List.copyOf(builder.sortBy);
        this.resultSortField = builder.resultSortField;
        this.resultSortDirection = builder.resultSortDirection;
        this.limit = builder.limit;
        this.batch = builder.batch;
        this.update = builder.update;
        this.collation = builder.collation;
    }

    /**
     * Creates a new Builder instance for constructing QueryOptions.
     *
     * @return a new Builder with default values
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Returns whether results should be returned in reverse order.
     *
     * @return true if the first SORTBY field is DESC, false otherwise
     */
    public boolean isReverse() {
        return !sortBy.isEmpty() && sortBy.getFirst().direction() == SortDirection.DESC;
    }

    /**
     * Returns the SORTBY fields in the given order.
     *
     * @return the sort fields, or an empty list if no sort was requested
     */
    public List<SortField> getSortBy() {
        return sortBy;
    }

    /**
     * Returns the name of the first SORTBY field, or null if no sort was requested.
     *
     * @return the sort field name, or null
     */
    public String getSortByField() {
        return sortBy.isEmpty() ? null : sortBy.getFirst().field();
    }

    /**
     * Returns the maximum number of documents to return in total, across all batches.
     *
     * @return the limit, or 0 if unlimited
     */
    public int limit() {
        return limit;
    }

    /**
     * Returns the maximum number of documents to return in a single batch.
     *
     * @return the batch size (0 to {@value QueryContext#MAXIMUM_BATCH})
     */
    public int batch() {
        return batch;
    }

    /**
     * Returns the field name used for in-memory result sorting, or null if not requested.
     *
     * @return the result sort field name, or null
     */
    public String getResultSortField() {
        return resultSortField;
    }

    /**
     * Returns the sort direction for in-memory result sorting.
     *
     * @return the result sort direction
     */
    public SortDirection getResultSortDirection() {
        return resultSortDirection;
    }

    public UpdateOptions update() {
        return update;
    }

    public Collation getCollation() {
        return collation;
    }

    /**
     * Builder for {@link QueryOptions}. Call {@link #build()} to create the immutable instance.
     */
    public static class Builder {
        private UpdateOptions update;
        private Collation collation;

        /**
         * Field name for in-memory result sorting. Defaults to null.
         */
        private String resultSortField;

        /**
         * Result sort direction. Defaults to ASC.
         */
        private SortDirection resultSortDirection = SortDirection.ASC;

        /**
         * The SORTBY fields in the given order. The list starts empty.
         */
        private final List<SortField> sortBy = new ArrayList<>();

        /**
         * Total document limit. Defaults to {@value QueryContext#DEFAULT_LIMIT}, which means unlimited.
         */
        private int limit = QueryContext.DEFAULT_LIMIT;

        /**
         * Batch size. Defaults to {@value QueryContext#DEFAULT_BATCH}.
         */
        private int batch = QueryContext.DEFAULT_BATCH;

        /**
         * Adds a SORTBY field after the fields already added.
         *
         * @param field     the field name to sort by
         * @param direction the sort direction of the field
         * @return this builder
         */
        public Builder sortBy(String field, SortDirection direction) {
            sortBy.add(new SortField(field, direction));
            return this;
        }

        /**
         * Sets the maximum number of documents to return in total, across all batches.
         *
         * @param limit the limit, or 0 for unlimited
         * @return this builder
         * @throws IllegalArgumentException if the limit is negative
         */
        public Builder limit(int limit) {
            if (limit < 0) {
                throw new IllegalArgumentException("Limit must be a non-negative integer");
            }
            this.limit = limit;
            return this;
        }

        /**
         * Sets the maximum number of documents to return in a single batch.
         *
         * @param batch the batch size (0 to {@value QueryContext#MAXIMUM_BATCH})
         * @return this builder
         * @throws IllegalArgumentException if the batch size is negative or exceeds the maximum
         */
        public Builder batch(int batch) {
            if (batch >= QueryContext.MAXIMUM_BATCH) {
                throw new IllegalArgumentException("Maximum batch size is " + QueryContext.MAXIMUM_BATCH);
            }
            if (batch < 0) {
                throw new IllegalArgumentException("Batch size must be a non-negative integer");
            }
            this.batch = batch;
            return this;
        }

        /**
         * Sets the field name to use for in-memory result sorting.
         *
         * @param resultSortField the field name to sort results by
         * @return this builder
         */
        public Builder resultSortField(String resultSortField) {
            this.resultSortField = resultSortField;
            return this;
        }

        /**
         * Sets the sort direction for in-memory result sorting.
         *
         * @param resultSortDirection the sort direction
         * @return this builder
         */
        public Builder resultSortDirection(SortDirection resultSortDirection) {
            this.resultSortDirection = resultSortDirection;
            return this;
        }

        public Builder update(UpdateOptions update) {
            this.update = update;
            return this;
        }

        public Builder collation(Collation collation) {
            this.collation = collation;
            return this;
        }

        public QueryOptions build() {
            return new QueryOptions(this);
        }
    }
}
