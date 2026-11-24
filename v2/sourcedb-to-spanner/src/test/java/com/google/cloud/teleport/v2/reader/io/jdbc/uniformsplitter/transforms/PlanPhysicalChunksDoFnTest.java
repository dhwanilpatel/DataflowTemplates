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
package com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.transforms;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PartitionColumn;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PhysicalChunkBoundaryQuery;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableIdentifier;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.cloud.teleport.v2.source.mysql.reader.io.jdbc.dialectadapter.mysql.MysqlDialectAdapter;
import com.google.cloud.teleport.v2.source.mysql.reader.io.jdbc.dialectadapter.mysql.MysqlDialectAdapter.MySqlVersion;
import com.google.common.collect.ImmutableList;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLSyntaxErrorException;
import java.sql.SQLTransientConnectionException;
import java.util.ArrayList;
import java.util.List;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link PlanPhysicalChunksDoFn}. */
@RunWith(JUnit4.class)
public class PlanPhysicalChunksDoFnTest {

  private static final TableIdentifier TABLE =
      TableIdentifier.builder().setDataSourceId("ds").setTableName("T").build();

  /** Probe queries for an empty and a non-empty table, in Derby. */
  private static final String EMPTY_PROBE = "SELECT 1 FROM SYSIBM.SYSDUMMY1 WHERE 1 = 0";

  private static final String NON_EMPTY_PROBE = "SELECT 1 FROM SYSIBM.SYSDUMMY1";

  @Test
  public void testPlanChunks_streamsContiguousChunks() throws SQLException {
    List<Range> chunks =
        plan(
            "SELECT * FROM (VALUES ('B', 300), ('D', 300), ('F', 300)) AS V(SPLIT, TOTAL)",
            EMPTY_PROBE);

    assertThat(chunks)
        .containsExactly(
            Range.forPhysicalChunk(TABLE, null, "B", 0),
            Range.forPhysicalChunk(TABLE, "B", "D", 1),
            Range.forPhysicalChunk(TABLE, "D", "F", 2),
            Range.forPhysicalChunk(TABLE, "F", null, 3))
        .inOrder();
  }

  @Test
  public void testPlanChunks_bindsValues() throws SQLException {
    List<Range> chunks = new ArrayList<>();
    try (Connection connection = TransformTestUtils.getConnection()) {
      PlanPhysicalChunksDoFn.planChunks(
          connection,
          TABLE,
          PhysicalChunkBoundaryQuery.create(
              "SELECT * FROM (VALUES ('B', 300), ('D', 300)) AS V(SPLIT, TOTAL)"
                  + " WHERE SPLIT > CAST(? AS VARCHAR(10)) AND TOTAL = ?",
              ImmutableList.of("A", 300),
              EMPTY_PROBE),
          chunks::add);
    }

    assertThat(chunks).hasSize(3);
  }

  @Test
  public void testPlanChunks_skipsNullAndRepeatedSplitPoints() throws SQLException {
    List<Range> chunks =
        plan(
            "SELECT * FROM (VALUES (CAST(NULL AS VARCHAR(10)), 300), ('B', 300), ('B', 300),"
                + " ('D', 300)) AS V(SPLIT, TOTAL)",
            EMPTY_PROBE);

    assertThat(chunks)
        .containsExactly(
            Range.forPhysicalChunk(TABLE, null, "B", 0),
            Range.forPhysicalChunk(TABLE, "B", "D", 1),
            Range.forPhysicalChunk(TABLE, "D", null, 2))
        .inOrder();
  }

  @Test
  public void testPlanChunks_smallTableIsOneChunk() throws SQLException {
    // Storage, but less than one chunk: no split points.
    List<Range> chunks =
        plan(
            "SELECT * FROM (VALUES (CAST(NULL AS VARCHAR(10)), 8192)) AS V(SPLIT, TOTAL)",
            NON_EMPTY_PROBE);

    assertThat(chunks).containsExactly(Range.forPhysicalChunk(TABLE, null, null, 0));
  }

  @Test
  public void testPlanChunks_noStorageAndNoRowsIsOneChunk() throws SQLException {
    List<Range> chunks =
        plan(
            "SELECT * FROM (VALUES (CAST(NULL AS VARCHAR(10)), CAST(NULL AS BIGINT)))"
                + " AS V(SPLIT, TOTAL)",
            EMPTY_PROBE);

    assertThat(chunks).containsExactly(Range.forPhysicalChunk(TABLE, null, null, 0));
  }

  @Test
  public void testPlanChunks_noStorageButRowsFails() {
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () ->
                plan(
                    "SELECT * FROM (VALUES (CAST(NULL AS VARCHAR(10)), 0)) AS V(SPLIT, TOTAL)",
                    NON_EMPTY_PROBE));

    assertThat(e).hasMessageThat().contains("shows no storage, but the table has rows");
  }

  @Test
  public void testPlanChunks_noRowsFromLayoutQueryIsCheckedLikeNoStorage() {
    assertThrows(
        IllegalStateException.class,
        () ->
            plan(
                "SELECT * FROM (VALUES ('B', 300)) AS V(SPLIT, TOTAL) WHERE 1 = 0",
                NON_EMPTY_PROBE));
  }

  @Test
  public void testIsRetriable() {
    assertThat(PlanPhysicalChunksDoFn.isRetriable(new SQLTransientConnectionException())).isTrue();
    assertThat(PlanPhysicalChunksDoFn.isRetriable(new SQLRecoverableException())).isTrue();
    assertThat(PlanPhysicalChunksDoFn.isRetriable(new SQLSyntaxErrorException())).isFalse();
    assertThat(PlanPhysicalChunksDoFn.isRetriable(new SQLException())).isFalse();
  }

  @Test
  public void testRejectsColumnRangeTables() {
    TableSplitSpecification columnRangeSpec =
        TableSplitSpecification.builder()
            .setTableIdentifier(TABLE)
            .setApproxRowCount(10L)
            .setPartitionColumns(
                ImmutableList.of(
                    PartitionColumn.builder()
                        .setColumnName("col1")
                        .setColumnClass(Integer.class)
                        .setColumnTypeName("INT")
                        .build()))
            .build();

    assertThrows(
        IllegalArgumentException.class,
        () ->
            new PlanPhysicalChunksDoFn(
                null,
                new MysqlDialectAdapter(MySqlVersion.DEFAULT),
                ImmutableList.of(columnRangeSpec)));
  }

  private static List<Range> plan(String sql, String probe) throws SQLException {
    List<Range> chunks = new ArrayList<>();
    try (Connection connection = TransformTestUtils.getConnection()) {
      long count =
          PlanPhysicalChunksDoFn.planChunks(
              connection,
              TABLE,
              PhysicalChunkBoundaryQuery.create(sql, ImmutableList.of(), probe),
              chunks::add);
      assertThat(count).isEqualTo(chunks.size());
    }
    return chunks;
  }
}
