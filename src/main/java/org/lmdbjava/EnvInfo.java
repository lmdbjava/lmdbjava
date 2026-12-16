/*
 * Copyright © 2016-2025 The LmdbJava Open Source Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lmdbjava;

/**
 * Environment information, as returned by {@link Env#info()}.
 *
 * @param lastPageNumber ID of the last used page
 * @param lastTransactionId ID of the last committed transaction
 * @param mapAddress address of map, if fixed
 * @param mapSize size of the data memory map
 * @param maxReaders max reader slots in the environment
 * @param numReaders max reader slots used in the environment
 */
public record EnvInfo(
    long lastPageNumber,
    long lastTransactionId,
    long mapAddress,
    long mapSize,
    int maxReaders,
    int numReaders) {}
