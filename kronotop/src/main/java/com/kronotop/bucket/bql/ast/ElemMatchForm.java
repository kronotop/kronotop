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

package com.kronotop.bucket.bql.ast;

/**
 * The kind of condition a $elemMatch body holds.
 */
public enum ElemMatchForm {
    /**
     * The body holds operators, such as {@code {"$gte": 80}}. They test the array element itself.
     */
    SCALAR,
    /**
     * The body holds field names, such as {@code {"status": "a"}}. They test the fields of an
     * element, so an element that is not a document never matches.
     */
    DOCUMENT
}
