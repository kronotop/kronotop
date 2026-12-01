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

import com.kronotop.bucket.SortField;
import com.kronotop.bucket.index.SortDirection;
import com.kronotop.server.IllegalCommandArgumentException;
import com.kronotop.server.Request;
import com.kronotop.server.Session;
import com.kronotop.server.resp3.RedisMessage;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.CharsetUtil;
import io.netty.util.DefaultAttributeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.params.provider.Arguments.arguments;

class AbstractBucketMessageTest {

    private final TestBucketMessage message = new TestBucketMessage();

    @Test
    void shouldParseBatchArgument() {
        // Behavior: BATCH followed by a positive integer sets the batch size.
        Request request = new TestRequest("bucket", "{}", "BATCH", "10");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.BATCH);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(10, args.getBatch());
    }

    @Test
    void shouldParseBatchArgumentCaseInsensitive() {
        // Behavior: BATCH argument parsing is case-insensitive.
        Request request = new TestRequest("bucket", "{}", "batch", "5");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.BATCH);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(5, args.getBatch());
    }

    @Test
    void shouldParseSortByArgument() {
        // Behavior: SORTBY followed by field name and direction sets sort configuration.
        Request request = new TestRequest("bucket", "{}", "SORTBY", "age", "ASC");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.SORTBY);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(List.of(new SortField("age", SortDirection.ASC)), args.getSortBy());
    }

    @Test
    void shouldParseSortByWithDescDirection() {
        // Behavior: SORTBY with DESC direction sets descending sort order.
        Request request = new TestRequest("bucket", "{}", "SORTBY", "name", "DESC");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.SORTBY);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(List.of(new SortField("name", SortDirection.DESC)), args.getSortBy());
    }

    @Test
    void shouldParseSortByArgumentCaseInsensitive() {
        // Behavior: SORTBY argument and direction parsing are case-insensitive.
        Request request = new TestRequest("bucket", "{}", "sortby", "field", "asc");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.SORTBY);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(List.of(new SortField("field", SortDirection.ASC)), args.getSortBy());
    }

    @Test
    void shouldParseBothBatchAndSortBy() {
        // Behavior: Multiple arguments can be combined in any order.
        Request request = new TestRequest("bucket", "{}", "BATCH", "20", "SORTBY", "created", "DESC");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.BATCH, QueryArgumentKey.SORTBY);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(20, args.getBatch());
        assertEquals(List.of(new SortField("created", SortDirection.DESC)), args.getSortBy());
    }

    @Test
    void shouldParseSortByWithMultipleFields() {
        // Behavior: SORTBY with two fields, where a comma ends the first direction ("ASC,"), returns both
        // sort fields in the given order.
        Request request = new TestRequest("bucket", "{}", "SORTBY", "status", "ASC,", "age", "DESC");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.SORTBY);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(List.of(
                new SortField("status", SortDirection.ASC),
                new SortField("age", SortDirection.DESC)
        ), args.getSortBy());
    }

    static Stream<Arguments> sortByCommaSpacings() {
        return Stream.of(
                arguments("comma as its own token", List.of("status", "ASC", ",", "age", "DESC")),
                arguments("comma attached to the next field", List.of("status", "ASC", ",age", "DESC")),
                arguments("comma with no space around it", List.of("status", "ASC,age", "DESC"))
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("sortByCommaSpacings")
    void shouldParseSortByCommaWithAnySpacing(String name, List<String> sortTokens) {
        // Behavior: SORTBY with two fields returns both sort fields in the given order, wherever the comma
        // between them is written: as its own token, attached to the next field, or with no space around it.
        List<String> tokens = new ArrayList<>(List.of("bucket", "{}", "SORTBY"));
        tokens.addAll(sortTokens);
        Request request = new TestRequest(tokens.toArray(String[]::new));
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.SORTBY);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(List.of(
                new SortField("status", SortDirection.ASC),
                new SortField("age", SortDirection.DESC)
        ), args.getSortBy());
    }

    @Test
    void shouldEndSortByAtDirectionWithoutComma() {
        // Behavior: SORTBY ends at the first direction without a comma. A field named like an argument
        // ("limit") is a sort field when it follows a comma, and BATCH after the last direction is an argument.
        Request request = new TestRequest("bucket", "{}", "SORTBY", "status", "ASC,", "limit", "DESC", "BATCH", "4");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.BATCH, QueryArgumentKey.SORTBY);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(List.of(
                new SortField("status", SortDirection.ASC),
                new SortField("limit", SortDirection.DESC)
        ), args.getSortBy());
        assertEquals(4, args.getBatch());
        assertEquals(0, args.getLimit());
    }

    @Test
    void shouldReturnEmptyArgumentsWhenNoArgumentsProvided() {
        // Behavior: When no optional arguments are provided, returns defaults (batch size 0, no sort fields).
        Request request = new TestRequest("bucket", "{}");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.BATCH, QueryArgumentKey.SORTBY);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(0, args.getBatch());
        assertEquals(0, args.getLimit());
        assertTrue(args.getSortBy().isEmpty());
    }

    @Test
    void shouldParseLimitArgument() {
        // Behavior: LIMIT, followed by a positive integer, sets the total document limit.
        Request request = new TestRequest("bucket", "{}", "LIMIT", "10");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.LIMIT);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(10, args.getLimit());
    }

    @Test
    void shouldParseLimitArgumentCaseInsensitive() {
        // Behavior: LIMIT argument parsing is case-insensitive.
        Request request = new TestRequest("bucket", "{}", "limit", "5");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.LIMIT);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(5, args.getLimit());
    }

    @Test
    void shouldAcceptZeroLimit() {
        // Behavior: LIMIT with zero is valid and means unlimited.
        Request request = new TestRequest("bucket", "{}", "LIMIT", "0");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.LIMIT);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(0, args.getLimit());
    }

    @Test
    void shouldThrowWhenLimitMissingValue() {
        // Behavior: LIMIT without a following value throws IllegalCommandArgumentException.
        Request request = new TestRequest("bucket", "{}", "LIMIT");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.LIMIT);

        IllegalCommandArgumentException ex = assertThrows(
                IllegalCommandArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertTrue(ex.getMessage().contains("LIMIT"));
    }

    @Test
    void shouldThrowWhenLimitIsNegative() {
        // Behavior: LIMIT with a negative value throws IllegalCommandArgumentException.
        Request request = new TestRequest("bucket", "{}", "LIMIT", "-5");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.LIMIT);

        IllegalCommandArgumentException ex = assertThrows(
                IllegalCommandArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertEquals("LIMIT argument must be followed by a non-negative integer", ex.getMessage());
    }

    @Test
    void shouldThrowWhenLimitNotSupported() {
        // Behavior: Using LIMIT when not in the supported set throws UnsupportedArgumentException.
        Request request = new TestRequest("bucket", "{}", "LIMIT", "10");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.BATCH);

        UnsupportedArgumentException ex = assertThrows(
                UnsupportedArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertTrue(ex.getMessage().contains("LIMIT"));
    }

    @Test
    void shouldParseBatchAndLimitTogether() {
        // Behavior: BATCH and LIMIT can be combined and are set independently.
        Request request = new TestRequest("bucket", "{}", "BATCH", "20", "LIMIT", "100");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.BATCH, QueryArgumentKey.LIMIT);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(20, args.getBatch());
        assertEquals(100, args.getLimit());
    }

    @Test
    void shouldParseCloseArgument() {
        // Behavior: CLOSE takes no value and sets the close flag.
        Request request = new TestRequest("bucket", "{}", "CLOSE");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.CLOSE);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertTrue(args.isClose());
    }

    @Test
    void shouldParseCloseArgumentCaseInsensitive() {
        // Behavior: CLOSE argument parsing is case-insensitive.
        Request request = new TestRequest("bucket", "{}", "close");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.CLOSE);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertTrue(args.isClose());
    }

    @Test
    void shouldNotSetCloseWhenCloseArgumentIsAbsent() {
        // Behavior: The close flag is false when CLOSE is not given.
        Request request = new TestRequest("bucket", "{}", "BATCH", "10");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.BATCH, QueryArgumentKey.CLOSE);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertFalse(args.isClose());
    }

    @Test
    void shouldParseCloseBetweenOtherArguments() {
        // Behavior: CLOSE does not consume the argument that follows it.
        Request request = new TestRequest("bucket", "{}", "BATCH", "10", "CLOSE", "LIMIT", "5");
        Set<QueryArgumentKey> supported = Set.of(
                QueryArgumentKey.BATCH, QueryArgumentKey.LIMIT, QueryArgumentKey.CLOSE);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertTrue(args.isClose());
        assertEquals(10, args.getBatch());
        assertEquals(5, args.getLimit());
    }

    @Test
    void shouldThrowWhenCloseIsGivenTwice() {
        // Behavior: A repeated CLOSE throws IllegalCommandArgumentException.
        Request request = new TestRequest("bucket", "{}", "CLOSE", "CLOSE");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.CLOSE);

        IllegalCommandArgumentException ex = assertThrows(
                IllegalCommandArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertEquals("Duplicate argument: 'CLOSE'", ex.getMessage());
    }

    @Test
    void shouldThrowWhenCloseNotSupported() {
        // Behavior: Using CLOSE when not in the supported set throws UnsupportedArgumentException.
        Request request = new TestRequest("bucket", "{}", "CLOSE");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.BATCH);

        UnsupportedArgumentException ex = assertThrows(
                UnsupportedArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertEquals("'CLOSE' is an unsupported argument", ex.getMessage());
    }

    @Test
    void shouldThrowOnUnknownArgument() {
        // Behavior: Unknown argument names throw IllegalCommandArgumentException.
        Request request = new TestRequest("bucket", "{}", "UNKNOWN");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.BATCH);

        IllegalCommandArgumentException ex = assertThrows(
                IllegalCommandArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertTrue(ex.getMessage().contains("Unknown"));
    }

    @Test
    void shouldThrowWhenBatchMissingValue() {
        // Behavior: BATCH without a following value throws IllegalCommandArgumentException.
        Request request = new TestRequest("bucket", "{}", "BATCH");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.BATCH);

        IllegalCommandArgumentException ex = assertThrows(
                IllegalCommandArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertTrue(ex.getMessage().contains("BATCH"));
    }

    @Test
    void shouldThrowWhenBatchIsNegative() {
        // Behavior: BATCH with a negative value throws IllegalCommandArgumentException.
        Request request = new TestRequest("bucket", "{}", "BATCH", "-5");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.BATCH);

        IllegalCommandArgumentException ex = assertThrows(
                IllegalCommandArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertEquals("BATCH argument must be followed by a non-negative integer", ex.getMessage());
    }

    @Test
    void shouldAcceptZeroBatch() {
        // Behavior: BATCH with zero is valid (falls back to the session default).
        Request request = new TestRequest("bucket", "{}", "BATCH", "0");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.BATCH);

        QueryArguments args = message.parseCommonQueryArguments(request, 2, supported);

        assertEquals(0, args.getBatch());
    }

    @Test
    void shouldThrowWhenSortByMissingFieldAndDirection() {
        // Behavior: SORTBY without field and direction throws IllegalCommandArgumentException.
        Request request = new TestRequest("bucket", "{}", "SORTBY");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.SORTBY);

        IllegalCommandArgumentException ex = assertThrows(
                IllegalCommandArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertTrue(ex.getMessage().contains("SORTBY"));
    }

    @Test
    void shouldThrowWhenSortByMissingDirection() {
        // Behavior: SORTBY with field but missing direction throws IllegalCommandArgumentException.
        Request request = new TestRequest("bucket", "{}", "SORTBY", "field");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.SORTBY);

        IllegalCommandArgumentException ex = assertThrows(
                IllegalCommandArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertTrue(ex.getMessage().contains("SORTBY"));
    }

    @Test
    void shouldThrowOnInvalidSortDirection() {
        // Behavior: Unknown sort direction (not ASC or DESC) throws IllegalCommandArgumentException.
        Request request = new TestRequest("bucket", "{}", "SORTBY", "field", "INVALID");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.SORTBY);

        IllegalCommandArgumentException ex = assertThrows(
                IllegalCommandArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertEquals("Unknown sort direction: 'INVALID'", ex.getMessage());
    }

    @Test
    void shouldThrowWhenSortByFieldsAreNotSeparatedByComma() {
        // Behavior: SORTBY with two fields and no comma between them throws IllegalCommandArgumentException,
        // because the second field is read as an unknown argument.
        Request request = new TestRequest("bucket", "{}", "SORTBY", "a", "ASC", "b", "DESC");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.SORTBY);

        IllegalCommandArgumentException ex = assertThrows(
                IllegalCommandArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertEquals("Unknown argument: 'B'", ex.getMessage());
    }

    @Test
    void shouldThrowWhenSortByEndsWithComma() {
        // Behavior: SORTBY that ends with a comma after the last direction throws
        // IllegalCommandArgumentException.
        Request request = new TestRequest("bucket", "{}", "SORTBY", "a", "ASC,");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.SORTBY);

        IllegalCommandArgumentException ex = assertThrows(
                IllegalCommandArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertEquals("SORTBY argument must be followed by a field name and direction (ASC or DESC)", ex.getMessage());
    }

    @Test
    void shouldThrowWhenBatchNotSupported() {
        // Behavior: Using BATCH when not in the supported set throws UnsupportedArgumentException.
        Request request = new TestRequest("bucket", "{}", "BATCH", "10");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.SORTBY);

        UnsupportedArgumentException ex = assertThrows(
                UnsupportedArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertTrue(ex.getMessage().contains("BATCH"));
    }

    @Test
    void shouldThrowWhenSortByNotSupported() {
        // Behavior: Using SORTBY when not in the supported set throws UnsupportedArgumentException.
        Request request = new TestRequest("bucket", "{}", "SORTBY", "field", "ASC");
        Set<QueryArgumentKey> supported = Set.of(QueryArgumentKey.BATCH);

        UnsupportedArgumentException ex = assertThrows(
                UnsupportedArgumentException.class,
                () -> message.parseCommonQueryArguments(request, 2, supported)
        );

        assertTrue(ex.getMessage().contains("SORTBY"));
    }

    /**
     * Concrete implementation for testing the protected method.
     */
    private static class TestBucketMessage extends AbstractBucketMessage {
        @Override
        public QueryArguments parseCommonQueryArguments(Request request, int index, Set<QueryArgumentKey> supportedArguments) {
            return super.parseCommonQueryArguments(request, index, supportedArguments);
        }
    }

    /**
     * Minimal Request implementation for testing.
     */
    private static class TestRequest extends DefaultAttributeMap implements Request {
        private final ArrayList<ByteBuf> arguments;

        TestRequest(String... args) {
            this.arguments = new ArrayList<>();
            for (String arg : args) {
                arguments.add(Unpooled.copiedBuffer(arg, CharsetUtil.UTF_8));
            }
        }

        @Override
        public ArrayList<ByteBuf> getArguments() {
            return arguments;
        }

        @Override
        public String getCommand() {
            return "TEST";
        }

        @Override
        public RedisMessage getRedisMessage() {
            return null;
        }

        @Override
        public Session getSession() {
            return null;
        }
    }
}
