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
package com.google.cloud.teleport.v2.source.oracle.reader.io.jdbc.dialectadapter.oracle;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.teleport.v2.reader.io.exception.RetriableSchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.exception.SchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.jdbc.JdbcSchemaReference;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PhysicalChunkBoundaryQuery;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PhysicalChunkTable;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PhysicalChunkTarget;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import javax.sql.DataSource;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for the physical chunk (ROWID range) methods of {@link OracleDialectAdapter}. */
@RunWith(JUnit4.class)
public class OracleDialectAdapterPhysicalChunkTest {

  private static final String HEAP_QUERY_WITH_HYBRID =
      String.format(OracleDialectAdapter.HEAP_TABLES_QUERY, OracleDialectAdapter.HYBRID_FILTER);
  private static final String HEAP_QUERY_WITHOUT_HYBRID =
      String.format(OracleDialectAdapter.HEAP_TABLES_QUERY, "");
  private static final JdbcSchemaReference SCHEMA =
      JdbcSchemaReference.builder().setDbName("ORCLPDB1").build();

  private final OracleDialectAdapter adapter = new OracleDialectAdapter();
  private DataSource dataSource;
  private Connection connection;
  private PreparedStatement layoutStatement;

  @Before
  public void setUp() throws SQLException {
    dataSource = mock(DataSource.class);
    connection = mock(Connection.class);
    DatabaseMetaData metaData = mock(DatabaseMetaData.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.getMetaData()).thenReturn(metaData);
    when(metaData.getUserName()).thenReturn("HR");
    layoutStatement = mock(PreparedStatement.class);
    when(connection.prepareStatement(OracleDialectAdapter.LAYOUT_READABLE_QUERY))
        .thenReturn(layoutStatement);
    ResultSet layoutResult = mock(ResultSet.class);
    when(layoutStatement.executeQuery()).thenReturn(layoutResult);
  }

  @Test
  public void testGetPhysicalChunkReadQuery() {
    assertThat(adapter.getPhysicalChunkReadQuery("\"T\"", false, false))
        .isEqualTo("SELECT * FROM \"T\"");
    assertThat(adapter.getPhysicalChunkReadQuery("T", true, false))
        .isEqualTo("SELECT * FROM \"T\" WHERE ROWID >= CHARTOROWID(?)");
    assertThat(adapter.getPhysicalChunkReadQuery("\"T\"", false, true))
        .isEqualTo("SELECT * FROM \"T\" WHERE ROWID < CHARTOROWID(?)");
    assertThat(adapter.getPhysicalChunkReadQuery("\"T\"", true, true))
        .isEqualTo("SELECT * FROM \"T\" WHERE ROWID >= CHARTOROWID(?) AND ROWID < CHARTOROWID(?)");
  }

  @Test
  public void testGetPhysicalChunkBoundaryQuery_defaultTarget() {
    PhysicalChunkTable table =
        PhysicalChunkTable.builder().setOwner("HR").setTableName("ORDERS").build();
    PhysicalChunkTarget target = PhysicalChunkTarget.withNumPartitions(null);

    PhysicalChunkBoundaryQuery query = adapter.getPhysicalChunkBoundaryQuery(table, target);

    assertThat(query.bindValues())
        .containsExactly(
            "HR",
            "ORDERS",
            target.targetChunkBytes(),
            target.minChunkBytes(),
            target.maxChunkBytes(),
            target.maxChunks())
        .inOrder();
    assertThat(countParameters(query.sql())).isEqualTo(query.bindValues().size());
    assertThat(query.sql()).contains("FROM DBA_EXTENTS E");
    assertThat(query.sql()).contains("JOIN ALL_OBJECTS O");
    assertThat(query.sql()).contains("DBMS_ROWID.ROWID_CREATE");
    assertThat(query.sql()).contains("WHEN E.RELATIVE_FNO = 1024");
    assertThat(query.sql())
        .contains(
            "GREATEST(LEAST(GREATEST(CAST(? AS NUMBER), CAST(? AS NUMBER)), CAST(? AS NUMBER)),"
                + " CEIL(C.TOTAL / CAST(? AS NUMBER)), 1)");
    assertThat(query.sql())
        .contains("X.BID + TRUNC((CEIL(X.CUM / S.CB) * S.CB + K.I * S.CB - X.CUM) / X.BS) BLK");
    assertThat(query.sql()).endsWith("ORDER BY R.OBJD, R.DBA");
    assertThat(query.nonEmptyProbeSql())
        .isEqualTo("SELECT 1 FROM \"HR\".\"ORDERS\" WHERE ROWNUM = 1");
  }

  @Test
  public void testGetPhysicalChunkBoundaryQuery_numPartitionsHint() {
    PhysicalChunkTable table =
        PhysicalChunkTable.builder().setOwner("HR").setTableName("ORDERS").build();
    PhysicalChunkTarget target = PhysicalChunkTarget.withNumPartitions(64L);

    PhysicalChunkBoundaryQuery query = adapter.getPhysicalChunkBoundaryQuery(table, target);

    assertThat(query.bindValues())
        .containsExactly(
            "HR", "ORDERS", 64L, target.minChunkBytes(), target.maxChunkBytes(), target.maxChunks())
        .inOrder();
    assertThat(countParameters(query.sql())).isEqualTo(query.bindValues().size());
    assertThat(query.sql())
        .contains(
            "GREATEST(LEAST(GREATEST(CEIL(C.TOTAL / CAST(? AS NUMBER)), CAST(? AS NUMBER)),"
                + " CAST(? AS NUMBER))");
  }

  @Test
  public void testGetPhysicalChunkBoundaryQuery_quotesNamesInProbe() {
    PhysicalChunkTable table =
        PhysicalChunkTable.builder().setOwner("Hr").setTableName("my\"table").build();

    PhysicalChunkBoundaryQuery query =
        adapter.getPhysicalChunkBoundaryQuery(table, PhysicalChunkTarget.withNumPartitions(null));

    // Names are bound as raw values in the layout query, and quoted in the probe.
    assertThat(query.bindValues().subList(0, 2)).containsExactly("Hr", "my\"table").inOrder();
    assertThat(query.nonEmptyProbeSql())
        .isEqualTo("SELECT 1 FROM \"Hr\".\"my\"\"table\" WHERE ROWNUM = 1");
  }

  @Test
  public void testDiscoverPhysicalChunkTables_returnsRequestedHeapTables() throws Exception {
    mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("ORDERS", 1000L, "OTHER", 5L));

    ImmutableMap<String, PhysicalChunkTable> tables =
        adapter.discoverPhysicalChunkTables(
            dataSource, SCHEMA, ImmutableList.of("ORDERS", "IOT_TABLE"));

    assertThat(tables)
        .containsExactly(
            "ORDERS",
            PhysicalChunkTable.builder()
                .setOwner("HR")
                .setTableName("ORDERS")
                .setApproxBytes(1000L)
                .build());
    verify(layoutStatement).executeQuery();
  }

  @Test
  public void testDiscoverPhysicalChunkTables_usesNamespaceAsOwner() throws Exception {
    PreparedStatement heapStatement =
        mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("ORDERS", 1000L));

    ImmutableMap<String, PhysicalChunkTable> tables =
        adapter.discoverPhysicalChunkTables(
            dataSource,
            JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("SALES").build(),
            ImmutableList.of("ORDERS"));

    verify(heapStatement).setString(1, "SALES");
    assertThat(tables.get("ORDERS").owner()).isEqualTo("SALES");
  }

  @Test
  public void testDiscoverPhysicalChunkTables_blankNamespaceFallsBackToUserName() throws Exception {
    PreparedStatement heapStatement =
        mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("ORDERS", 1000L));

    ImmutableMap<String, PhysicalChunkTable> tables =
        adapter.discoverPhysicalChunkTables(
            dataSource,
            JdbcSchemaReference.builder().setDbName("ORCLPDB1").setNamespace("").build(),
            ImmutableList.of("ORDERS"));

    verify(heapStatement).setString(1, "HR");
    assertThat(tables.get("ORDERS").owner()).isEqualTo("HR");
  }

  @Test
  public void testDiscoverPhysicalChunkTables_noHeapTablesSkipsLayoutCheck() throws Exception {
    mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("OTHER", 5L));

    assertThat(adapter.discoverPhysicalChunkTables(dataSource, SCHEMA, ImmutableList.of("ORDERS")))
        .isEmpty();
    verify(connection, never()).prepareStatement(OracleDialectAdapter.LAYOUT_READABLE_QUERY);
  }

  @Test
  public void testDiscoverPhysicalChunkTables_beforeOracle19c() throws Exception {
    PreparedStatement hybridStatement = mock(PreparedStatement.class);
    when(connection.prepareStatement(HEAP_QUERY_WITH_HYBRID)).thenReturn(hybridStatement);
    when(hybridStatement.executeQuery())
        .thenThrow(
            new SQLException("ORA-00904: \"T\".\"HYBRID\": invalid identifier", "42000", 904));
    mockHeapTables(HEAP_QUERY_WITHOUT_HYBRID, ImmutableMap.of("ORDERS", 1000L));

    assertThat(
            adapter
                .discoverPhysicalChunkTables(dataSource, SCHEMA, ImmutableList.of("ORDERS"))
                .keySet())
        .containsExactly("ORDERS");
  }

  @Test
  public void testDiscoverPhysicalChunkTables_layoutNotReadableFailsWithGrant() throws Exception {
    mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("ORDERS", 1000L));
    when(layoutStatement.executeQuery())
        .thenThrow(new SQLException("ORA-00942: table or view does not exist", "42000", 942));

    SchemaDiscoveryException e =
        assertThrows(
            SchemaDiscoveryException.class,
            () ->
                adapter.discoverPhysicalChunkTables(
                    dataSource, SCHEMA, ImmutableList.of("ORDERS")));

    assertThat(e.getCause()).hasMessageThat().contains("Grant SELECT on SYS.DBA_EXTENTS");
    assertThat(e.getCause()).hasMessageThat().contains("SELECT_CATALOG_ROLE");
  }

  @Test
  public void testDiscoverPhysicalChunkTables_insufficientPrivilegesFailsWithGrant()
      throws Exception {
    mockHeapTables(HEAP_QUERY_WITH_HYBRID, ImmutableMap.of("ORDERS", 1000L));
    when(layoutStatement.executeQuery())
        .thenThrow(new SQLException("ORA-01031: insufficient privileges", "42000", 1031));

    assertThrows(
        SchemaDiscoveryException.class,
        () -> adapter.discoverPhysicalChunkTables(dataSource, SCHEMA, ImmutableList.of("ORDERS")));
  }

  @Test
  public void testDiscoverPhysicalChunkTables_otherErrorsAreRetriable() throws Exception {
    when(connection.prepareStatement(anyString()))
        .thenThrow(
            new SQLException("ORA-12514: listener does not know of service", "08006", 12514));

    assertThrows(
        RetriableSchemaDiscoveryException.class,
        () -> adapter.discoverPhysicalChunkTables(dataSource, SCHEMA, ImmutableList.of("ORDERS")));
  }

  @Test
  public void testDiscoverPhysicalChunkTables_noTables() throws Exception {
    assertThat(adapter.discoverPhysicalChunkTables(dataSource, SCHEMA, ImmutableList.of()))
        .isEmpty();
    verify(dataSource, never()).getConnection();
  }

  private PreparedStatement mockHeapTables(String query, ImmutableMap<String, Long> heapTables)
      throws SQLException {
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet resultSet = mock(ResultSet.class);
    when(connection.prepareStatement(query)).thenReturn(statement);
    when(statement.executeQuery()).thenReturn(resultSet);
    ImmutableList<String> names = heapTables.keySet().asList();
    Boolean[] more = new Boolean[names.size()];
    for (int i = 0; i < names.size(); i++) {
      more[i] = i < names.size() - 1;
    }
    if (names.isEmpty()) {
      when(resultSet.next()).thenReturn(false);
      return statement;
    }
    when(resultSet.next()).thenReturn(true, more);
    when(resultSet.getString(1))
        .thenReturn(names.get(0), names.subList(1, names.size()).toArray(new String[0]));
    when(resultSet.getLong(2))
        .thenReturn(
            heapTables.get(names.get(0)),
            names.subList(1, names.size()).stream().map(heapTables::get).toArray(Long[]::new));
    return statement;
  }

  private static long countParameters(String sql) {
    return sql.chars().filter(c -> c == '?').count();
  }
}
