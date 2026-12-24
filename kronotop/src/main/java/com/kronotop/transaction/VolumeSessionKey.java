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

package com.kronotop.transaction;

import com.kronotop.volume.Prefix;

/**
 * Identifies the volume session that a session keeps for one volume. Each shard has its own volume, so the
 * key holds the shard id next to the prefix.
 *
 * @param prefix  the prefix that scopes the volume session
 * @param shardId the id of the shard that owns the volume
 */
public record VolumeSessionKey(Prefix prefix, int shardId) {
}
