/*
 * Copyright (C) 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
package com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range;

import java.io.Serializable;

/**
 * Target passed to {@link
 * com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.UniformSplitterDBAdapter#getBoundaryQuery}
 * specifying what boundary or split points are being queried.
 *
 * <p>For {@link SplitStrategy#COLUMN_RANGE}, this is the {@link PartitionColumn} whose min/max
 * bounds are queried. Other strategies (such as {@link SplitStrategy#PHYSICAL_CHUNK}) pass their
 * own target (for example {@link SplitMetadata} or a per-partition descriptor).
 */
public interface BoundaryTarget extends Serializable {}
