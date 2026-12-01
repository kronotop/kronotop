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

package com.kronotop.bucket.handlers.protocol;

import com.kronotop.KronotopException;
import com.kronotop.bucket.Collation;
import com.kronotop.bucket.index.SortDirection;

import java.util.ArrayList;
import java.util.List;

/**
 * Holds the optional arguments parsed from BUCKET.QUERY, BUCKET.DELETE and BUCKET.UPDATE.
 * A field keeps its default value when its argument is not given.
 *
 * @see QueryArgumentKey
 */
public class QueryArguments {
    private int batch;
    private int limit;
    private final List<SortField> sortBy = new ArrayList<>();
    private String resultSortBy;
    private SortDirection resultSortDirection;
    private byte[] projection;
    private Collation collation;
    private String namespace;
    private boolean close;

    /**
     * Returns the batch size, or 0 if not specified.
     */
    public int getBatch() {
        return batch;
    }

    public void setBatch(int batch) {
        this.batch = batch;
    }

    /**
     * Returns the total document limit, or 0 if not specified. Zero means unlimited.
     */
    public int getLimit() {
        return limit;
    }

    public void setLimit(int limit) {
        this.limit = limit;
    }

    /**
     * Returns the SORTBY fields in the given order, or an empty list if not specified.
     */
    public List<SortField> getSortBy() {
        return sortBy;
    }

    public void addSortBy(SortField sortField) {
        sortBy.add(sortField);
    }

    /**
     * Returns the only SORTBY field, or null if SORTBY is not specified.
     *
     * @throws KronotopException if SORTBY has more than one field
     */
    public SortField singleSortBy() {
        // TODO: Temporary, placeholder method
        if (sortBy.isEmpty()) {
            return null;
        }
        if (sortBy.size() > 1) {
            throw new KronotopException("SORTBY does not support more than one field yet");
        }
        return sortBy.getFirst();
    }

    /**
     * Returns the result sort field name, or null if not specified.
     */
    public String getResultSortBy() {
        return resultSortBy;
    }

    public void setResultSortBy(String resultSortBy) {
        this.resultSortBy = resultSortBy;
    }

    /**
     * Returns the result sort direction (ASC or DESC), or null if not specified.
     */
    public SortDirection getResultSortDirection() {
        return resultSortDirection;
    }

    public void setResultSortDirection(SortDirection resultSortDirection) {
        this.resultSortDirection = resultSortDirection;
    }

    /**
     * Returns the projection specification bytes, or null if not specified.
     */
    public byte[] getProjection() {
        return projection;
    }

    public void setProjection(byte[] projection) {
        this.projection = projection;
    }

    public Collation getCollation() {
        return collation;
    }

    public void setCollation(Collation collation) {
        this.collation = collation;
    }

    /**
     * Returns the namespace given on the command, or null if not specified.
     */
    public String getNamespace() {
        return namespace;
    }

    public void setNamespace(String namespace) {
        this.namespace = namespace;
    }

    /**
     * Returns true if the cursor must be closed when the command returns.
     */
    public boolean isClose() {
        return close;
    }

    public void setClose(boolean close) {
        this.close = close;
    }
}
