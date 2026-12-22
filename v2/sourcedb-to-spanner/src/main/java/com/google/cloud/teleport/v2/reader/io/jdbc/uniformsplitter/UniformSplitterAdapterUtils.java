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
package com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter;

import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionColumn;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.SplitStrategy;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import javax.annotation.Nullable;

/** Shared validation helpers for dialect implementations of {@link UniformSplitterDBAdapter}. */
public final class UniformSplitterAdapterUtils {

  private UniformSplitterAdapterUtils() {}

  /**
   * Validates that {@code tableSplitSpecification} uses {@link SplitStrategy#COLUMN_RANGE} (and
   * that {@code range}, if provided, is not a physical chunk range) and returns its partition
   * column names.
   */
  public static ImmutableList<String> getColumnRangePartitionColumns(
      TableSplitSpecification tableSplitSpecification, @Nullable Range range) {
    if (tableSplitSpecification.splitStrategy() != SplitStrategy.COLUMN_RANGE) {
      throw new UnsupportedOperationException(
          "Split strategy "
              + tableSplitSpecification.splitStrategy()
              + " is not supported by this dialect");
    }
    if (range != null) {
      Preconditions.checkArgument(
          !range.isPhysicalChunk(),
          "Got physical chunk range %s for column-range table %s",
          range,
          tableSplitSpecification.tableIdentifier());
    }
    return tableSplitSpecification.partitionColumns().stream()
        .map(PartitionColumn::columnName)
        .collect(ImmutableList.toImmutableList());
  }

  /**
   * Validates that {@code tableSplitSpecification} uses {@link SplitStrategy#COLUMN_RANGE} and that
   * {@code partitionColumn} is non-null, returning {@code partitionColumn}.
   */
  public static PartitionColumn requireColumnRangeBoundaryColumn(
      TableSplitSpecification tableSplitSpecification, @Nullable PartitionColumn partitionColumn) {
    if (tableSplitSpecification.splitStrategy() != SplitStrategy.COLUMN_RANGE) {
      throw new UnsupportedOperationException(
          "Split strategy "
              + tableSplitSpecification.splitStrategy()
              + " is not supported by this dialect");
    }
    Preconditions.checkArgument(
        partitionColumn != null,
        "PartitionColumn is required for column-range boundary query on table %s",
        tableSplitSpecification.tableIdentifier());
    return partitionColumn;
  }
}
