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

package com.kronotop.bucket.optimizer;

import com.kronotop.bucket.index.ScanDirection;
import com.kronotop.bucket.index.SingleFieldIndexDefinition;
import com.kronotop.bucket.index.SingleFieldSortOrder;
import com.kronotop.bucket.planner.Operator;
import com.kronotop.bucket.planner.physical.*;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Reorders the children of AND and OR nodes so short-circuit evaluation does less work.
 * <p>
 * The ordering uses no statistics. It ranks each child with a lightweight heuristic based on operator type, index
 * availability, and node kind. It never changes the access path or estimates real cardinality, so results stay the
 * same; only the evaluation order changes.
 * <ul>
 * <li>AND: most selective child first, so a failing condition stops the rest early.</li>
 * <li>OR: least selective child first, so a matching condition succeeds early.</li>
 * </ul>
 * <p>
 * The ranking prefers indexed conditions over unindexed ones, equality over range operators, and PhysicalIndexScan
 * over PhysicalRangeScan over PhysicalFullScan.
 */
public class SelectivityBasedOrderingRule implements PhysicalOptimizationRule {

    @Override
    public PhysicalNode apply(PlannerContext context, PhysicalNode node) {
        SelectivityEstimator estimator = new SelectivityEstimator(context);

        return switch (node) {
            case PhysicalAnd and -> optimizeAnd(context, and, estimator);
            case PhysicalOr or -> optimizeOr(context, or, estimator);
            case PhysicalNot not -> new PhysicalNot(context.nextId(), apply(context, not.child()));
            case PhysicalElemMatch elemMatch -> new PhysicalElemMatch(
                    context.nextId(),
                    elemMatch.selector(),
                    apply(context, elemMatch.subPlan())
            );
            default -> node; // No optimization for other nodes
        };
    }

    /**
     * Optimize AND operations by ordering conditions from most to least selective.
     * This allows early termination when a highly selective condition fails.
     */
    private PhysicalNode optimizeAnd(PlannerContext context, PhysicalAnd and, SelectivityEstimator estimator) {
        List<PhysicalNode> optimizedChildren = new ArrayList<>();

        // First, recursively optimize children
        for (PhysicalNode child : and.children()) {
            optimizedChildren.add(apply(context, child));
        }

        // Sort children by selectivity (most selective first for AND)
        optimizedChildren.sort(Comparator.comparingDouble(estimator::estimateSelectivity));

        // Return simplified structure
        if (optimizedChildren.size() == 1) {
            return optimizedChildren.getFirst();
        } else if (!optimizedChildren.equals(and.children())) {
            // Only create new node if order changed or children were optimized
            return new PhysicalAnd(context.nextId(), optimizedChildren);
        } else {
            return and;
        }
    }

    /**
     * Optimize OR operations by ordering conditions from least to most selective.
     * This allows better short-circuiting when a less selective condition succeeds early.
     */
    private PhysicalNode optimizeOr(PlannerContext context, PhysicalOr or, SelectivityEstimator estimator) {
        List<PhysicalNode> optimizedChildren = new ArrayList<>();

        // First, recursively optimize children
        for (PhysicalNode child : or.children()) {
            optimizedChildren.add(apply(context, child));
        }

        // Sort children by selectivity (the least selective first for OR)
        optimizedChildren.sort(Comparator.comparingDouble(estimator::estimateSelectivity).reversed());

        // Return simplified structure
        if (optimizedChildren.size() == 1) {
            return optimizedChildren.getFirst();
        } else if (!optimizedChildren.equals(or.children())) {
            // Only create new node if order changed or children were optimized
            return new PhysicalOr(context.nextId(), optimizedChildren);
        } else {
            return or;
        }
    }

    @Override
    public String getName() {
        return "SelectivityBasedOrdering";
    }

    @Override
    public int getPriority() {
        return 60;
    }

    @Override
    public boolean canApply(PhysicalNode node) {
        return switch (node) {
            case PhysicalAnd and -> and.children().size() > 1;
            case PhysicalOr or -> or.children().size() > 1;
            case PhysicalNot ignored -> true;
            case PhysicalElemMatch ignored -> true;
            default -> false;
        };
    }

    /**
     * Estimates the selectivity cost of a physical node.
     * Lower values mean fewer expected results.
     * When sortByField is set, gives priority to index scans on that field.
     */
    private record SelectivityEstimator(PlannerContext context) {

        /**
         * Estimates the selectivity cost of a physical node.
         *
         * @param node the physical node to estimate
         * @return estimated cost (lower = more selective)
         */
        public double estimateSelectivity(PhysicalNode node) {
            return switch (node) {
                case PhysicalIndexScan indexScan -> estimateIndexScanSelectivity(indexScan);
                case PhysicalRangeScan rangeScan -> estimateRangeScanSelectivity(rangeScan);
                case PhysicalIndexIntersection intersection -> estimateIntersectionSelectivity(intersection);
                case PhysicalCompoundIndexScan compoundScan -> estimateCompoundIndexScanSelectivity(compoundScan);
                case PhysicalFullScan fullScan -> estimateFullScanSelectivity(fullScan);
                case PhysicalFilter filter -> estimateFilterSelectivity(filter);
                case PhysicalAnd and -> estimateAndSelectivity(and);
                case PhysicalOr or -> estimateOrSelectivity(or);
                case PhysicalNot not -> estimateNotSelectivity(not);
                case PhysicalElemMatch elemMatch -> estimateElemMatchSelectivity(elemMatch);
                case PhysicalTrue ignored -> 0.0; // Always true, very low selectivity
                case PhysicalFalse ignored -> 1.0; // Always false, the highest selectivity
            };
        }

        private double estimateIndexScanSelectivity(PhysicalIndexScan indexScan) {
            if (!(indexScan.node() instanceof PhysicalFilter filter)) {
                return 20.0; // Default for non-filter index scan
            }

            // Prioritize index matching SORTBY field to guarantee sorted results
            if (providesSortOrder(indexScan.index())) {
                return 1.0; // Highest priority for SORTBY index
            }

            // Base selectivity for indexed operations is good
            double baseCost = 10.0;

            // Adjust based on operator type
            return baseCost + getOperatorSelectivityAdjustment(filter.op());
        }

        private double estimateRangeScanSelectivity(PhysicalRangeScan rangeScan) {
            // Prioritize range scan matching SORTBY field to guarantee sorted results
            if (providesSortOrder(rangeScan.index())) {
                return 1.0; // Highest priority for SORTBY index
            }

            // Range scans are generally less selective than equality index scans
            // but better than full scans since they use indexes
            return 15.0;
        }

        // Returns true if a scan of the index returns its entries in the SORTBY order. A scan
        // without an index cannot.
        private boolean providesSortOrder(SingleFieldIndexDefinition index) {
            return context != null && index != null
                    && SingleFieldSortOrder.resolve(index, context.getSortBy()) != ScanDirection.NONE;
        }

        private double estimateIntersectionSelectivity(PhysicalIndexIntersection intersection) {
            // Index intersections are typically very selective since they
            // combine multiple indexed conditions
            return 5.0 + (intersection.indexes().size() * 2.0);
        }

        private double estimateCompoundIndexScanSelectivity(PhysicalCompoundIndexScan compoundScan) {
            // Compound index scans are very selective since they use a single
            // multi-field index to satisfy multiple conditions
            return 4.0 + (compoundScan.filters().size() * 1.5);
        }

        private double estimateFullScanSelectivity(PhysicalFullScan fullScan) {
            if (!(fullScan.node() instanceof PhysicalFilter filter)) {
                return 100.0; // Full scan without a filter is the worst case
            }

            // Full scans are expensive, but the operator type still matters
            double baseCost = 80.0;
            return baseCost + getOperatorSelectivityAdjustment(filter.op());
        }

        private double estimateFilterSelectivity(PhysicalFilter filter) {
            // Raw filters without index information - estimate based on operator
            double baseCost = 40.0;
            return baseCost + getOperatorSelectivityAdjustment(filter.op());
        }

        private double estimateAndSelectivity(PhysicalAnd and) {
            // AND operations combine selectivity - take the minimum (most selective)
            return and.children().stream()
                    .mapToDouble(this::estimateSelectivity)
                    .min()
                    .orElse(50.0);
        }

        private double estimateOrSelectivity(PhysicalOr or) {
            // OR operations reduce selectivity - take the maximum (least selective)
            return or.children().stream()
                    .mapToDouble(this::estimateSelectivity)
                    .max()
                    .orElse(50.0);
        }

        private double estimateNotSelectivity(PhysicalNot not) {
            // NOT operations invert selectivity
            double childSelectivity = estimateSelectivity(not.child());
            return 100.0 - childSelectivity;
        }

        private double estimateElemMatchSelectivity(PhysicalElemMatch elemMatch) {
            // Element match operations are moderately selective
            return 30.0 + estimateSelectivity(elemMatch.subPlan()) * 0.5;
        }

        /**
         * Get selectivity adjustment based on the operator type.
         * Lower values are more selective.
         */
        private double getOperatorSelectivityAdjustment(Operator op) {
            return switch (op) {
                case EQ -> 0.0;    // Equality is most selective
                case NE -> 10.0;   // Not equal is least selective
                case LT, LTE, GT, GTE -> 5.0;  // Range operators are moderately selective
                case IN -> 2.0;    // IN is fairly selective
                case NIN -> 8.0;   // NOT IN is less selective
                case EXISTS -> 15.0; // EXISTS is not very selective
                case SIZE -> 10.0; // SIZE is moderately selective
                case ALL -> 6.0;   // ALL is moderately selective
                case REGEX -> 10.0; // REGEX runs as a full scan, treated as not very selective
            };
        }
    }
}