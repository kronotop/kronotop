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

import com.apple.foundationdb.KeyValue;
import com.apple.foundationdb.Transaction;
import com.apple.foundationdb.async.AsyncIterable;
import com.kronotop.bucket.Collation;
import com.kronotop.bucket.CollatorCache;
import com.kronotop.bucket.bql.ast.BinaryVal;
import com.kronotop.bucket.bql.ast.BqlValue;
import com.kronotop.bucket.bql.ast.StringVal;
import com.kronotop.bucket.index.IndexMaintainer;
import com.kronotop.bucket.index.IndexValueCodec;
import com.kronotop.bucket.index.SingleFieldIndexDefinition;
import com.kronotop.bucket.planner.Operator;

import java.util.List;

public class IndexScanNode extends AbstractScanNode implements ScanNode {
    private final SingleFieldIndexDefinition index;
    private final IndexScanPredicate predicate;

    public IndexScanNode(int id, SingleFieldIndexDefinition index, IndexScanPredicate predicate) {
        super(id);
        this.index = index;
        this.predicate = predicate;
    }

    public IndexScanPredicate predicate() {
        return predicate;
    }

    @Override
    public SingleFieldIndexDefinition getIndexDefinition() {
        return index;
    }

    @Override
    public void execute(QueryContext ctx, Transaction tr) {
        SingleFieldScanSetup setup = setupSingleFieldScan(ctx, index);
        List<BqlValue> parameters = setup.parameters();
        Collation collation = IndexMaintainer.resolveCollation(index, ctx.metadata());

        SelectorPair selectors = resolveSelectors(ctx, setup.state(), () -> SelectorCalculator.calculate(
                new IndexScanContext(
                        setup.indexSubspace(),
                        predicate,
                        index,
                        parameters,
                        collation,
                        ctx.env().collatorCache()
                )));

        AsyncIterable<KeyValue> indexEntries = getRange(
                tr, ctx,
                selectors.begin(),
                selectors.end(),
                setup.state().getLimit(),
                setup.shouldReverse()
        );

        DocumentLocationSink sink = ctx.sinks().loadOrCreateDocumentLocationSink(id());
        byte[] lastKey = null;
        int counter = 0;
        IndexScanPredicate effectivePredicate = collationAwarePredicate(parameters, collation, ctx.env().collatorCache());
        for (KeyValue indexEntry : indexEntries) {
            IndexScanResult scanResult = ctx.env().documentRetriever().extractFromIndexScanWithValue(setup.indexSubspace(), indexEntry);
            DocumentLocation location = scanResult.location();
            lastKey = indexEntry.getKey();
            Object rawIndexValue = IndexValueCodec.decode(scanResult.rawIndexValue(), index.sortDirection(), index.nullPosition());
            BqlValue indexValue = createBqlValueFromIndexValue(rawIndexValue, index.bsonType(), collation);
            if (effectivePredicate.test(indexValue, parameters)) {
                location.setIndexKey(lastKey);
                sink.append(location);
            }
            counter++;
        }
        if (lastKey != null) {
            ctx.env().cursorManager().savePosition(setup.state(), lastKey);
        }
        setup.state().setExhausted(counter <= 0);
    }

    /**
     * Returns the predicate that tests the values read from the index. An index with a collation
     * stores collation keys, so the string operand of NE is replaced by its collation key.
     */
    private IndexScanPredicate collationAwarePredicate(List<BqlValue> parameters, Collation collation, CollatorCache collatorCache) {
        if (collation == null || predicate.op() != Operator.NE) {
            return predicate;
        }
        if (!(predicate.operand().resolve(parameters) instanceof StringVal(String str))) {
            return predicate;
        }
        byte[] collationKey = (byte[]) IndexMaintainer.applyCollation(str, collation, collatorCache);
        return new IndexScanPredicate(
                predicate.id(), predicate.selector(), predicate.op(),
                new Operand.Literal(new BinaryVal(collationKey)));
    }
}
