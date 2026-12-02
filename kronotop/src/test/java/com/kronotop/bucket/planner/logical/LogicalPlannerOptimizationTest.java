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

package com.kronotop.bucket.planner.logical;

import com.kronotop.bucket.bql.BqlParser;
import com.kronotop.bucket.bql.ast.BqlExpr;
import com.kronotop.bucket.planner.Operator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * Tests for the LogicalPlanner optimization passes. An empty $in is the FALSE constant and an
 * empty $nin is the TRUE constant in these tests.
 */
class LogicalPlannerOptimizationTest {

    private LogicalPlanner planner;

    @BeforeEach
    void setUp() {
        planner = new LogicalPlanner();
    }

    // Constant Folding Transform Tests

    @Nested
    @DisplayName("Constant Folding Transform Tests")
    class ConstantFoldingTests {

        @Test
        @DisplayName("AND with FALSE should become FALSE")
        void shouldFoldAndWithFalse() {
            // Behavior: An AND of a filter and an empty $in, which is FALSE, becomes LogicalFalse.
            BqlExpr expr = BqlParser.parse("""
                    {
                      "$and": [
                        { "selector1": "value1" },
                        { "tags": { "$in": [] } }
                      ]
                    }
                    """);

            LogicalNode result = planner.plan(expr);

            assertInstanceOf(LogicalFalse.class, result);
        }

        @Test
        @DisplayName("OR with TRUE should become TRUE")
        void shouldFoldOrWithTrue() {
            // Behavior: An OR of a filter and an empty $nin, which is TRUE, becomes LogicalTrue.
            BqlExpr expr = BqlParser.parse("""
                    {
                      "$or": [
                        { "selector1": "value1" },
                        { "tags": { "$nin": [] } }
                      ]
                    }
                    """);

            LogicalNode result = planner.plan(expr);

            assertInstanceOf(LogicalTrue.class, result);
        }

        @Test
        @DisplayName("AND with only TRUE children should become TRUE")
        void shouldFoldAndWithOnlyTrueChildren() {
            // Behavior: An AND of two empty $nin conditions, both TRUE, becomes LogicalTrue.
            BqlExpr expr = BqlParser.parse("""
                    {
                      "$and": [
                        { "selector1": { "$nin": [] } },
                        { "selector2": { "$nin": [] } }
                      ]
                    }
                    """);

            LogicalNode result = planner.plan(expr);

            assertInstanceOf(LogicalTrue.class, result);
        }

        @Test
        @DisplayName("OR with only FALSE children should become FALSE")
        void shouldFoldOrWithOnlyFalseChildren() {
            // Behavior: An OR of two empty $in conditions, both FALSE, becomes LogicalFalse.
            BqlExpr expr = BqlParser.parse("""
                    {
                      "$or": [
                        { "selector1": { "$in": [] } },
                        { "selector2": { "$in": [] } }
                      ]
                    }
                    """);

            LogicalNode result = planner.plan(expr);

            assertInstanceOf(LogicalFalse.class, result);
        }

        @Test
        @DisplayName("NOT(TRUE) should become FALSE")
        void shouldFoldNotTrue() {
            // Behavior: A $not of an empty $nin, which is TRUE, becomes LogicalFalse.
            BqlExpr expr = BqlParser.parse("""
                    {
                      "$not": { "status": { "$nin": [] } }
                    }
                    """);

            LogicalNode result = planner.plan(expr);

            assertInstanceOf(LogicalFalse.class, result);
        }

        @Test
        @DisplayName("NOT(FALSE) should become TRUE")
        void shouldFoldNotFalse() {
            // Behavior: A $not of an empty $in, which is FALSE, becomes LogicalTrue.
            BqlExpr expr = BqlParser.parse("""
                    {
                      "$not": { "status": { "$in": [] } }
                    }
                    """);

            LogicalNode result = planner.plan(expr);

            assertInstanceOf(LogicalTrue.class, result);
        }

        @Test
        @DisplayName("ElemMatch with FALSE condition should become FALSE")
        void shouldFoldElemMatchWithFalse() {
            // Behavior: An $elemMatch on items whose condition is an empty $in, which is FALSE,
            // becomes LogicalFalse.
            BqlExpr expr = BqlParser.parse("""
                    {
                      "items": {
                        "$elemMatch": { "status": { "$in": [] } }
                      }
                    }
                    """);

            LogicalNode result = planner.plan(expr);

            assertInstanceOf(LogicalFalse.class, result);
        }

        @Test
        @DisplayName("ElemMatch with TRUE condition should stay an ElemMatch")
        void shouldKeepElemMatchWithTrue() {
            // Behavior: An $elemMatch on items whose condition is an empty $nin, which is TRUE,
            // stays a LogicalElemMatch with a LogicalTrue sub-plan, because the array still needs
            // at least one element.
            BqlExpr expr = BqlParser.parse("""
                    {
                      "items": {
                        "$elemMatch": { "status": { "$nin": [] } }
                      }
                    }
                    """);

            LogicalNode result = planner.plan(expr);

            LogicalElemMatch elemMatch = assertInstanceOf(LogicalElemMatch.class, result);
            assertEquals("items", elemMatch.selector());
            assertInstanceOf(LogicalTrue.class, elemMatch.subPlan());
        }
    }

    // Transform Pipeline Integration Tests

    @Nested
    @DisplayName("Transform Pipeline Integration Tests")
    class TransformPipelineIntegrationTests {

        @Test
        @DisplayName("Complex optimization pipeline should work correctly")
        void shouldHandleComplexOptimizationPipeline() {
            // Behavior: A query with nested ANDs, an empty $nin and a double $not becomes one AND
            // of three filters: the nested ANDs are flattened, the empty $nin is TRUE and is
            // dropped, and NOT(NOT(deleted = false)) becomes deleted = false.
            BqlExpr expr = BqlParser.parse("""
                    {
                      "$and": [
                        { "tenant_id": "123" },
                        {
                          "$and": [
                            { "status": "active" },
                            { "role": { "$nin": [] } }
                          ]
                        },
                        {
                          "$not": {
                            "$not": { "deleted": false }
                          }
                        }
                      ]
                    }
                    """);

            LogicalNode result = planner.plan(expr);

            assertInstanceOf(LogicalAnd.class, result);
            LogicalAnd andNode = (LogicalAnd) result;
            assertEquals(3, andNode.children().size());

            // All children should be filters
            for (LogicalNode child : andNode.children()) {
                assertInstanceOf(LogicalFilter.class, child);
            }
        }

        @Test
        @DisplayName("Optimization with custom pipeline should work")
        void shouldOptimizeWithCustomPipeline() {
            // Create planner with only basic transforms (no advanced optimizations)
            // Note: Inner classes are private, so we test the absence of optimization differently
            LogicalPlanner basicPlanner = new LogicalPlanner(List.of());

            BqlExpr expr = BqlParser.parse("""
                    {
                      "$and": [
                        { "status": "active" },
                        { "status": "deleted" }
                      ]
                    }
                    """);

            LogicalNode result = basicPlanner.plan(expr);

            // Without optimization transforms, the contradiction remains undetected
            // and we get the raw AND structure
            assertInstanceOf(LogicalAnd.class, result);
            LogicalAnd andNode = (LogicalAnd) result;
            assertEquals(2, andNode.children().size());
        }

        @Test
        @DisplayName("All optimization passes should be idempotent")
        void shouldBeIdempotent() {
            // Behavior: Planning the same expression twice, an AND of a filter and an empty $in,
            // gives the same plan both times, and that plan is LogicalFalse.
            BqlExpr expr = BqlParser.parse("""
                    {
                      "$and": [
                        { "status": "active" },
                        { "tags": { "$in": [] } }
                      ]
                    }
                    """);

            // Run optimization multiple times
            LogicalNode result1 = planner.plan(expr);
            LogicalNode result2 = planner.plan(expr);

            // Results should be identical
            assertEquals(result1.toString(), result2.toString());
            assertInstanceOf(LogicalFalse.class, result1);
            assertInstanceOf(LogicalFalse.class, result2);
        }

        @Test
        @DisplayName("Optimization should preserve semantics")
        void shouldPreserveSemantics() {
            // Test that optimization doesn't change the logical meaning
            BqlExpr expr = BqlParser.parse("""
                    {
                      "$and": [
                        { "tenant_id": "123" },
                        { "priority": { "$gte": 1 } },
                        { "priority": { "$lte": 10 } }
                      ]
                    }
                    """);

            LogicalNode result = planner.plan(expr);

            // Should preserve all conditions (no contradictions or tautologies)
            assertInstanceOf(LogicalAnd.class, result);
            LogicalAnd andNode = (LogicalAnd) result;
            assertEquals(3, andNode.children().size());

            // All conditions should be preserved
            LogicalFilter tenantFilter = (LogicalFilter) andNode.children().get(0);
            LogicalFilter minPriorityFilter = (LogicalFilter) andNode.children().get(1);
            LogicalFilter maxPriorityFilter = (LogicalFilter) andNode.children().get(2);

            assertEquals("tenant_id", tenantFilter.selector());
            assertEquals("priority", minPriorityFilter.selector());
            assertEquals("priority", maxPriorityFilter.selector());
            assertEquals(Operator.GTE, minPriorityFilter.op());
            assertEquals(Operator.LTE, maxPriorityFilter.op());
        }
    }

    // Edge Cases and Error Conditions

    @Nested
    @DisplayName("Edge Cases and Error Conditions")
    class EdgeCasesTests {

        @Test
        @DisplayName("Empty AND should become TRUE")
        void shouldHandleEmptyAnd() {
            BqlExpr expr = BqlParser.parse("{ \"$and\": [] }");

            LogicalNode result = planner.plan(expr);

            assertInstanceOf(LogicalTrue.class, result);
        }

        @Test
        @DisplayName("Empty OR should become FALSE")
        void shouldHandleEmptyOr() {
            BqlExpr expr = BqlParser.parse("{ \"$or\": [] }");

            LogicalNode result = planner.plan(expr);

            assertInstanceOf(LogicalFalse.class, result);
        }

        @Test
        @DisplayName("Single child AND should be simplified")
        void shouldSimplifySingleChildAnd() {
            BqlExpr expr = BqlParser.parse("""
                    {
                      "$and": [
                        { "status": "active" }
                      ]
                    }
                    """);

            LogicalNode result = planner.plan(expr);

            // Single child AND should be simplified to just the child
            assertInstanceOf(LogicalFilter.class, result);
            LogicalFilter filter = (LogicalFilter) result;
            assertEquals("status", filter.selector());
            assertEquals(Operator.EQ, filter.op());
        }

        @Test
        @DisplayName("Single child OR should be simplified")
        void shouldSimplifySingleChildOr() {
            BqlExpr expr = BqlParser.parse("""
                    {
                      "$or": [
                        { "category": "electronics" }
                      ]
                    }
                    """);

            LogicalNode result = planner.plan(expr);

            // Single child OR should be simplified to just the child
            assertInstanceOf(LogicalFilter.class, result);
            LogicalFilter filter = (LogicalFilter) result;
            assertEquals("category", filter.selector());
            assertEquals(Operator.EQ, filter.op());
        }

        @Test
        @DisplayName("Very deep nesting should be optimized correctly")
        void shouldOptimizeVeryDeepNesting() {
            // Behavior: Three nested ANDs around a filter on selector1 and an empty $nin become
            // the filter on selector1 alone: the ANDs are flattened and the empty $nin, which is
            // TRUE, is dropped.
            BqlExpr expr = BqlParser.parse("""
                    {
                      "$and": [
                        {
                          "$and": [
                            {
                              "$and": [
                                { "selector1": "value1" },
                                { "selector2": { "$nin": [] } }
                              ]
                            }
                          ]
                        }
                      ]
                    }
                    """);

            LogicalNode result = planner.plan(expr);

            assertInstanceOf(LogicalFilter.class, result);
            LogicalFilter filter = (LogicalFilter) result;
            assertEquals("selector1", filter.selector());
        }
    }
}
