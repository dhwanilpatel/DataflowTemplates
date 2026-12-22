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

import com.google.auto.value.AutoValue;
import com.google.common.collect.ImmutableList;
import javax.annotation.Nullable;

/**
 * Query returned by {@link
 * com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.UniformSplitterDBAdapter#getBoundaryQuery}
 * to compute boundaries or split points for a table.
 */
@AutoValue
public abstract class BoundaryQuery {

  /** SQL query returning the boundary or split points. */
  public abstract String sql();

  /**
   * Static bind values for {@link #sql()}, in order. Empty when parameters are bound dynamically
   * from a parent range (as in {@link SplitStrategy#COLUMN_RANGE}).
   */
  public abstract ImmutableList<Object> bindValues();

  /**
   * Optional query returning a row if the table has any rows and no rows otherwise. Used by
   * layout-based strategies (such as {@link SplitStrategy#PHYSICAL_CHUNK}) when the layout shows no
   * storage so that a non-empty table is never read as a single chunk by mistake.
   */
  @Nullable
  public abstract String nonEmptyProbeSql();

  /** Creates a boundary query with SQL only (no static bind values or non-empty probe). */
  public static BoundaryQuery ofSql(String sql) {
    return create(sql, ImmutableList.of(), null);
  }

  /** Creates a boundary query with SQL, ordered bind values, and an optional non-empty probe. */
  public static BoundaryQuery create(
      String sql, ImmutableList<Object> bindValues, @Nullable String nonEmptyProbeSql) {
    return new AutoValue_BoundaryQuery(sql, bindValues, nonEmptyProbeSql);
  }
}
