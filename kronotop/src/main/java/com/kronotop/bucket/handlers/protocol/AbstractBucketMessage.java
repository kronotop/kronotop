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
import com.kronotop.bucket.handlers.CollationHelper;
import com.kronotop.bucket.index.SortDirection;
import com.kronotop.internal.ProtocolMessageUtil;
import com.kronotop.internal.StringUtil;
import com.kronotop.server.IllegalCommandArgumentException;
import com.kronotop.server.ProtocolMessage;
import com.kronotop.server.Request;
import io.netty.buffer.ByteBuf;

import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

public abstract class AbstractBucketMessage implements ProtocolMessage<Void> {
    protected static final String COLLATION_SPECIFICATION = "a collation specification";
    private static final String FIELD_AND_DIRECTION = "a field name and direction (ASC or DESC)";
    private static final String SORT_DIRECTION = "sort direction";
    private static final char SORT_FIELD_SEPARATOR = ',';
    // Splits a token at each comma and keeps the comma as its own part.
    private static final Pattern SORT_FIELD_SEPARATOR_BOUNDARY = Pattern.compile("(?<=,)|(?=,)");

    @Override
    public Void getKey() {
        return null;
    }

    @Override
    public List<Void> getKeys() {
        return List.of();
    }

    private QueryArgumentKey valueOfArgument(String raw) {
        try {
            return QueryArgumentKey.valueOf(raw);
        } catch (IllegalArgumentException e) {
            throw ProtocolMessageUtil.unknownArgument(raw);
        }
    }

    /**
     * Reads the comma-separated SORTBY fields that follow the keyword at index {@code i}.
     *
     * @param tokens    the command arguments
     * @param i         the index of the SORTBY keyword
     * @param arguments the arguments that receive the sort fields
     * @return the index of the last token that belongs to SORTBY
     * @throws IllegalCommandArgumentException if a field has no direction or a comma has no field after it
     */
    private int parseSortBy(List<ByteBuf> tokens, int i, QueryArguments arguments) {
        String field = null;
        boolean separatorExpected = false;
        int next = i + 1;
        for (; next < tokens.size(); next++) {
            ByteBuf token = tokens.get(next);
            // Check the first byte only: reading the token consumes it, and the caller still has to read it.
            if (separatorExpected && !(token.isReadable() && token.getByte(token.readerIndex()) == SORT_FIELD_SEPARATOR)) {
                break;
            }
            for (String part : SORT_FIELD_SEPARATOR_BOUNDARY.split(ProtocolMessageUtil.readAsString(token))) {
                if (separatorExpected) {
                    separatorExpected = false;
                } else if (field == null) {
                    field = part;
                } else {
                    arguments.addSortBy(new SortField(field, ProtocolMessageUtil.readEnum(
                            SortDirection.class, part, SORT_DIRECTION)));
                    field = null;
                    separatorExpected = true;
                }
            }
        }
        if (!separatorExpected) {
            throw ProtocolMessageUtil.illegalValue(QueryArgumentKey.SORTBY.name(), FIELD_AND_DIRECTION);
        }
        return next - 1;
    }

    protected QueryArguments parseCommonQueryArguments(Request request, int index, Set<QueryArgumentKey> supportedArguments) {
        QueryArguments arguments = new QueryArguments();
        long seen = 0;
        for (int i = index; i < request.getArguments().size(); i++) {
            String raw = StringUtil.toUpperCaseAscii(ProtocolMessageUtil.readAsString(request.getArguments().get(i)));
            QueryArgumentKey argument = valueOfArgument(raw);
            seen = ProtocolMessageUtil.markArgumentSeen(seen, argument, argument.name());
            switch (argument) {
                case BATCH -> {
                    if (!supportedArguments.contains(QueryArgumentKey.BATCH)) {
                        throw new UnsupportedArgumentException(QueryArgumentKey.BATCH);
                    }
                    ByteBuf value = ProtocolMessageUtil.requireValue(
                            request.getArguments(), i, argument.name(), ProtocolMessageUtil.NON_NEGATIVE_INTEGER);
                    int batch = ProtocolMessageUtil.readAsInteger(value);
                    if (batch < 0) {
                        throw ProtocolMessageUtil.illegalValue(argument.name(), ProtocolMessageUtil.NON_NEGATIVE_INTEGER);
                    }
                    arguments.setBatch(batch);
                    i++;
                }
                case LIMIT -> {
                    if (!supportedArguments.contains(QueryArgumentKey.LIMIT)) {
                        throw new UnsupportedArgumentException(QueryArgumentKey.LIMIT);
                    }
                    ByteBuf value = ProtocolMessageUtil.requireValue(
                            request.getArguments(), i, argument.name(), ProtocolMessageUtil.NON_NEGATIVE_INTEGER);
                    int limit = ProtocolMessageUtil.readAsInteger(value);
                    if (limit < 0) {
                        throw ProtocolMessageUtil.illegalValue(argument.name(), ProtocolMessageUtil.NON_NEGATIVE_INTEGER);
                    }
                    arguments.setLimit(limit);
                    i++;
                }
                case SORTBY -> {
                    if (!supportedArguments.contains(QueryArgumentKey.SORTBY)) {
                        throw new UnsupportedArgumentException(QueryArgumentKey.SORTBY);
                    }
                    i = parseSortBy(request.getArguments(), i, arguments);
                }
                case RESULTSORT -> {
                    if (!supportedArguments.contains(QueryArgumentKey.RESULTSORT)) {
                        throw new UnsupportedArgumentException(QueryArgumentKey.RESULTSORT);
                    }
                    if (request.getArguments().size() <= i + 2) {
                        throw ProtocolMessageUtil.illegalValue(argument.name(), FIELD_AND_DIRECTION);
                    }
                    arguments.setResultSortBy(ProtocolMessageUtil.readAsString(request.getArguments().get(i + 1)));
                    arguments.setResultSortDirection(ProtocolMessageUtil.readEnum(
                            SortDirection.class, request.getArguments().get(i + 2), SORT_DIRECTION));
                    i += 2;
                }
                case PROJECTION -> {
                    if (!supportedArguments.contains(QueryArgumentKey.PROJECTION)) {
                        throw new UnsupportedArgumentException(QueryArgumentKey.PROJECTION);
                    }
                    ByteBuf value = ProtocolMessageUtil.requireValue(
                            request.getArguments(), i, argument.name(), "a projection specification");
                    arguments.setProjection(ProtocolMessageUtil.readAsByteArray(value));
                    i++;
                }
                case COLLATION -> {
                    if (!supportedArguments.contains(QueryArgumentKey.COLLATION)) {
                        throw new UnsupportedArgumentException(QueryArgumentKey.COLLATION);
                    }
                    ByteBuf value = ProtocolMessageUtil.requireValue(
                            request.getArguments(), i, argument.name(), COLLATION_SPECIFICATION);
                    byte[] data = ProtocolMessageUtil.readAsByteArray(value);
                    arguments.setCollation(CollationHelper.deserializeAndValidate(data));
                    i++;
                }
                case NAMESPACE -> {
                    if (!supportedArguments.contains(QueryArgumentKey.NAMESPACE)) {
                        throw new UnsupportedArgumentException(QueryArgumentKey.NAMESPACE);
                    }
                    ByteBuf value = ProtocolMessageUtil.requireValue(
                            request.getArguments(), i, argument.name(), ProtocolMessageUtil.NAMESPACE_PATH);
                    arguments.setNamespace(ProtocolMessageUtil.readAsString(value));
                    i++;
                }
                case CLOSE -> {
                    if (!supportedArguments.contains(QueryArgumentKey.CLOSE)) {
                        throw new UnsupportedArgumentException(QueryArgumentKey.CLOSE);
                    }
                    arguments.setClose(true);
                }
            }
        }
        return arguments;
    }
}
