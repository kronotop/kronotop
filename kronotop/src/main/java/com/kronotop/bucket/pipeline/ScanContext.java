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

import com.apple.foundationdb.directory.DirectorySubspace;
import com.kronotop.bucket.Collation;
import com.kronotop.bucket.CollatorCache;
import com.kronotop.bucket.bql.ast.BqlValue;
import com.kronotop.bucket.index.CompoundIndexDefinition;
import com.kronotop.bucket.index.SingleFieldIndexDefinition;

import java.util.Collections;
import java.util.List;

/**
 * Input for building the selectors that cover a whole scan. Each scan strategy (index scan, full
 * scan, range scan, compound index scan) has its own subclass.
 */
abstract class ScanContext {
    private final DirectorySubspace indexSubspace;
    private final List<BqlValue> parameters;

    protected ScanContext(DirectorySubspace indexSubspace) {
        this(indexSubspace, Collections.emptyList());
    }

    protected ScanContext(DirectorySubspace indexSubspace, List<BqlValue> parameters) {
        this.indexSubspace = indexSubspace;
        this.parameters = parameters;
    }

    /**
     * Returns the FDB directory subspace containing the index entries.
     */
    public DirectorySubspace indexSubspace() {
        return indexSubspace;
    }

    /**
     * Returns the parameter list for resolving Param operands.
     */
    public List<BqlValue> getParameters() {
        return parameters;
    }
}

/**
 * Input for an index scan with an equality or comparison predicate on a single field index.
 */
class IndexScanContext extends ScanContext {
    private final IndexScanPredicate predicate;
    private final SingleFieldIndexDefinition index;
    private final Collation collation;
    private final CollatorCache collatorCache;

    public IndexScanContext(DirectorySubspace subspace, IndexScanPredicate predicate,
                            SingleFieldIndexDefinition indexDefinition, List<BqlValue> parameters,
                            Collation collation, CollatorCache collatorCache) {
        super(subspace, parameters);
        this.predicate = predicate;
        this.index = indexDefinition;
        this.collation = collation;
        this.collatorCache = collatorCache;
    }

    public IndexScanPredicate predicate() {
        return predicate;
    }

    public SingleFieldIndexDefinition index() {
        return index;
    }

    public Collation collation() {
        return collation;
    }

    public CollatorCache collatorCache() {
        return collatorCache;
    }
}

/**
 * Input for a full scan, which reads every entry of the primary index.
 */
class FullScanContext extends ScanContext {
    public FullScanContext(DirectorySubspace subspace) {
        super(subspace);
    }
}

/**
 * Input for a compound index scan with an equality prefix and an optional range on the field
 * after that prefix.
 */
class CompoundScanContext extends ScanContext {
    private final CompoundIndexDefinition index;
    private final List<CompoundIndexScanNode.CompoundIndexScanFilter> filters;
    private final Collation collation;
    private final CollatorCache collatorCache;

    public CompoundScanContext(DirectorySubspace subspace, CompoundIndexDefinition index,
                               List<CompoundIndexScanNode.CompoundIndexScanFilter> filters,
                               List<BqlValue> parameters, Collation collation, CollatorCache collatorCache) {
        super(subspace, parameters);
        this.index = index;
        this.filters = filters;
        this.collation = collation;
        this.collatorCache = collatorCache;
    }

    public CompoundIndexDefinition index() {
        return index;
    }

    public List<CompoundIndexScanNode.CompoundIndexScanFilter> filters() {
        return filters;
    }

    public Collation collation() {
        return collation;
    }

    public CollatorCache collatorCache() {
        return collatorCache;
    }
}

/**
 * Input for a range scan with a bounded predicate, for example a $gt and $lt combination.
 */
class RangeScanContext extends ScanContext {
    private final RangeScanPredicate predicate;
    private final SingleFieldIndexDefinition index;
    private final Collation collation;
    private final CollatorCache collatorCache;

    public RangeScanContext(DirectorySubspace subspace, RangeScanPredicate predicate,
                            SingleFieldIndexDefinition index, List<BqlValue> parameters,
                            Collation collation, CollatorCache collatorCache) {
        super(subspace, parameters);
        this.predicate = predicate;
        this.index = index;
        this.collation = collation;
        this.collatorCache = collatorCache;
    }

    public RangeScanPredicate predicate() {
        return predicate;
    }

    public SingleFieldIndexDefinition index() {
        return index;
    }

    public Collation collation() {
        return collation;
    }

    public CollatorCache collatorCache() {
        return collatorCache;
    }
}