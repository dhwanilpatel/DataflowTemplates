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

import com.google.cloud.teleport.v2.constants.MetricCounters;
import com.google.cloud.teleport.v2.reader.io.exception.RetriableSchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.exception.SchemaDiscoveryException;
import com.google.cloud.teleport.v2.reader.io.jdbc.JdbcSchemaReference;
import com.google.cloud.teleport.v2.reader.io.jdbc.dialectadapter.DialectAdapter;
import com.google.cloud.teleport.v2.reader.io.jdbc.rowmapper.JdbcSourceRowMapper;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PhysicalChunkBoundaryQuery;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PhysicalChunkTable;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PhysicalChunkTarget;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.stringmapper.CollationReference;
import com.google.cloud.teleport.v2.reader.io.schema.SourceColumnIndexInfo;
import com.google.cloud.teleport.v2.spanner.migrations.schema.SourceColumnType;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTransientConnectionException;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class OracleDialectAdapter implements DialectAdapter {

  private final Counter schemaDiscoveryErrors =
      Metrics.counter(JdbcSourceRowMapper.class, MetricCounters.READER_SCHEMA_DISCOVERY_ERRORS);
  private static final Logger LOGGER = LoggerFactory.getLogger(OracleDialectAdapter.class);
  private static final int UNCONSTRAINED_NUMBER_SCALE = -127;

  private String quote(String identifier) {
    if (identifier == null) {
      return null;
    }
    if (identifier.startsWith("\"") && identifier.endsWith("\"")) {
      return identifier; // Already quoted
    }
    return "\"" + identifier + "\"";
  }

  private String addWhereClause(String query, ImmutableList<String> partitionColumns) {
    if (partitionColumns.isEmpty()) {
      return query;
    }
    StringBuilder queryBuilder = new StringBuilder(query + " WHERE ");
    boolean firstDone = false;
    for (String partitionColumn : partitionColumns) {
      if (firstDone) {
        queryBuilder.append(" AND ");
      }
      queryBuilder.append("((TO_CHAR(?) IN ('0', 'false', 'FALSE')) OR ");
      String quotedPart = quote(partitionColumn);
      queryBuilder.append(
          String.format(
              "(%1$s >= ? AND (%1$s < ? OR (TO_CHAR(?) IN ('1', 'true', 'TRUE') AND %1$s = ?)))",
              quotedPart));
      queryBuilder.append(")");
      firstDone = true;
    }
    return queryBuilder.toString();
  }

  @Override
  public String getReadQuery(String tableName, ImmutableList<String> partitionColumns) {
    return addWhereClause("SELECT * FROM " + quote(tableName), partitionColumns);
  }

  @Override
  public String getCountQuery(
      String tableName, ImmutableList<String> partitionColumns, long timeoutMillis) {
    return addWhereClause("SELECT COUNT(*) FROM " + quote(tableName), partitionColumns);
  }

  @Override
  public String getBoundaryQuery(
      String tableName, ImmutableList<String> partitionColumns, String colName) {
    return addWhereClause(
        "SELECT MIN(" + quote(colName) + "), MAX(" + quote(colName) + ") FROM " + quote(tableName),
        partitionColumns);
  }

  @Override
  public boolean checkForTimeout(SQLException exception) {
    if (exception instanceof java.sql.SQLTimeoutException) {
      return true;
    }
    int errorCode = exception.getErrorCode();
    if (errorCode == 1013 || errorCode == 3156) {
      // ORA-01013: user requested cancel (query timeout)
      // ORA-03156: OCI call timed out
      return true;
    }
    return false;
  }

  @Override
  public String getCollationsOrderQuery(String dbCharset, String dbCollation, boolean padSpace) {
    return "SELECT 1 FROM DUAL WHERE 1=0";
  }

  /**
   * Heap tables of an owner. Excluded: index-organized, clustered, temporary, nested, external,
   * secondary and dropped tables, which have no heap segment of their own that can be read by ROWID
   * range. The size is {@code NUM_ROWS * AVG_ROW_LEN} from optimizer statistics, or 0 if unknown.
   */
  @VisibleForTesting
  static final String HEAP_TABLES_QUERY =
      "SELECT T.TABLE_NAME, NVL(T.NUM_ROWS * T.AVG_ROW_LEN, 0) FROM ALL_TABLES T"
          + " WHERE T.OWNER = ? AND T.IOT_TYPE IS NULL AND T.TEMPORARY = 'N'"
          + " AND T.NESTED = 'NO' AND T.CLUSTER_NAME IS NULL"
          + " AND T.SECONDARY = 'N' AND T.DROPPED = 'NO'"
          + "%s"
          + " AND NOT EXISTS (SELECT 1 FROM ALL_EXTERNAL_TABLES X"
          + " WHERE X.OWNER = T.OWNER AND X.TABLE_NAME = T.TABLE_NAME)";

  /** Also excludes hybrid partitioned tables (part internal, part external). Oracle 19c+. */
  @VisibleForTesting static final String HYBRID_FILTER = " AND T.HYBRID = 'NO'";

  /** Checks that the reader can read the extent map, without reading it. */
  @VisibleForTesting
  static final String LAYOUT_READABLE_QUERY = "SELECT 1 FROM DBA_EXTENTS WHERE 1 = 0";

  /** ORA-00904: invalid identifier. */
  private static final int ORA_INVALID_IDENTIFIER = 904;

  /** ORA-00942: table or view does not exist. Also raised when the view isn't granted. */
  private static final int ORA_TABLE_OR_VIEW_DOES_NOT_EXIST = 942;

  /** ORA-01031: insufficient privileges. */
  private static final int ORA_INSUFFICIENT_PRIVILEGES = 1031;

  /**
   * In bigfile tablespaces the relative file number is always 1024, and the file and block fields
   * of a ROWID together hold a 32-bit block number.
   */
  private static final long BIGFILE_RELATIVE_FNO = 1024;

  /** Blocks addressable by the block field of a ROWID (2^22). */
  private static final long ROWID_BLOCKS_PER_FILE = 4194304;

  /**
   * Heap tables are read by ROWID range: reading a range of ROWIDs reads that part of the table
   * with large sequential reads, while a primary key range costs an index lookup and a random block
   * read per row.
   *
   * <p>Chunks are planned from {@code DBA_EXTENTS}, the only view that gives the file and block of
   * each extent. If the reader can't read it, this fails with an error naming the grant, rather
   * than silently reading large tables by primary key range.
   */
  @Override
  public ImmutableMap<String, PhysicalChunkTable> discoverPhysicalChunkTables(
      javax.sql.DataSource dataSource,
      JdbcSchemaReference sourceSchemaReference,
      ImmutableList<String> tables)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    if (tables.isEmpty()) {
      return ImmutableMap.of();
    }
    try (Connection conn = dataSource.getConnection()) {
      String owner =
          (sourceSchemaReference.namespace() != null
                  && !sourceSchemaReference.namespace().isBlank())
              ? sourceSchemaReference.namespace()
              : conn.getMetaData().getUserName();
      ImmutableMap<String, Long> heapTables = discoverHeapTables(conn, owner);
      ImmutableMap.Builder<String, PhysicalChunkTable> eligibleBuilder = ImmutableMap.builder();
      for (String table : tables) {
        Long approxBytes = heapTables.get(table);
        if (approxBytes != null) {
          eligibleBuilder.put(
              table,
              PhysicalChunkTable.builder()
                  .setOwner(owner)
                  .setTableName(table)
                  .setApproxBytes(approxBytes)
                  .build());
        }
      }
      ImmutableMap<String, PhysicalChunkTable> eligible = eligibleBuilder.build();
      if (!eligible.isEmpty()) {
        checkLayoutReadable(conn, owner);
      }
      LOGGER.info(
          "Oracle tables read by ROWID range for owner {}: {}; other tables are read by primary key"
              + " range.",
          owner,
          eligible.keySet());
      return eligible;
    } catch (SchemaDiscoveryException e) {
      schemaDiscoveryErrors.inc();
      throw e;
    } catch (SQLException e) {
      LOGGER.warn(
          String.format(
              "Error while discovering tables to read by ROWID range for datasource=%s db=%s,"
                  + " cause=%s",
              dataSource, sourceSchemaReference, e));
      schemaDiscoveryErrors.inc();
      throw new RetriableSchemaDiscoveryException(e);
    }
  }

  private static ImmutableMap<String, Long> discoverHeapTables(Connection conn, String owner)
      throws SQLException {
    try {
      return queryHeapTables(conn, owner, String.format(HEAP_TABLES_QUERY, HYBRID_FILTER));
    } catch (SQLException e) {
      if (e.getErrorCode() != ORA_INVALID_IDENTIFIER) {
        throw e;
      }
      // Before Oracle 19c, ALL_TABLES has no HYBRID column (and there are no hybrid tables).
      return queryHeapTables(conn, owner, String.format(HEAP_TABLES_QUERY, ""));
    }
  }

  private static ImmutableMap<String, Long> queryHeapTables(
      Connection conn, String owner, String query) throws SQLException {
    Map<String, Long> heapTables = new HashMap<>();
    try (PreparedStatement statement = conn.prepareStatement(query)) {
      statement.setString(1, owner);
      try (ResultSet rs = statement.executeQuery()) {
        while (rs.next()) {
          heapTables.put(rs.getString(1), rs.getLong(2));
        }
      }
    }
    return ImmutableMap.copyOf(heapTables);
  }

  private static void checkLayoutReadable(Connection conn, String owner)
      throws SQLException, SchemaDiscoveryException {
    try (PreparedStatement statement = conn.prepareStatement(LAYOUT_READABLE_QUERY);
        ResultSet rs = statement.executeQuery()) {
      rs.next();
    } catch (SQLException e) {
      if (e.getErrorCode() == ORA_TABLE_OR_VIEW_DOES_NOT_EXIST
          || e.getErrorCode() == ORA_INSUFFICIENT_PRIVILEGES) {
        throw new SchemaDiscoveryException(
            new SQLException(
                String.format(
                    "Heap tables of %s are read by ROWID range, which needs the table layout from"
                        + " DBA_EXTENTS, but the reader can't read it. Grant SELECT on"
                        + " SYS.DBA_EXTENTS (or SELECT_CATALOG_ROLE) to the reader.",
                    owner),
                e.getSQLState(),
                e.getErrorCode(),
                e));
      }
      throw e;
    }
  }

  /**
   * ROWID split points from the table's extent map, a split point every chunk of allocated bytes,
   * walking the extents of every segment of the table (one per partition) in ROWID order. This is
   * how {@code DBMS_PARALLEL_EXECUTE.CREATE_CHUNKS_BY_ROWID} splits a table. It reads only the data
   * dictionary, so planning takes seconds regardless of table size.
   *
   * <p>A split point is the ROWID of row 0 of a block. Split points are ordered by data object id
   * and block address, the order Oracle compares ROWIDs in. The chunk size follows {@link
   * PhysicalChunkTarget#chunkBytes(long)}, using the table's real allocated bytes.
   */
  @Override
  public PhysicalChunkBoundaryQuery getPhysicalChunkBoundaryQuery(
      PhysicalChunkTable table, PhysicalChunkTarget target) {
    ImmutableList.Builder<Object> bindValues = ImmutableList.builder();
    bindValues.add(table.owner(), table.tableName());
    String targetExpression;
    if (target.numPartitions() != null) {
      targetExpression = "CEIL(C.TOTAL / CAST(? AS NUMBER))";
      bindValues.add(target.numPartitions());
    } else {
      targetExpression = "CAST(? AS NUMBER)";
      bindValues.add(target.targetChunkBytes());
    }
    bindValues.add(target.minChunkBytes(), target.maxChunkBytes(), target.maxChunks());
    String sql =
        "WITH X AS ("
            + "SELECT O.DATA_OBJECT_ID OBJD, E.RELATIVE_FNO RFNO, E.BLOCK_ID BID, E.BLOCKS BLKS,"
            + " E.BYTES / E.BLOCKS BS,"
            + " CASE WHEN E.RELATIVE_FNO = "
            + BIGFILE_RELATIVE_FNO
            + " THEN 1 ELSE 0 END BIG,"
            + " NVL(SUM(E.BYTES) OVER (ORDER BY O.DATA_OBJECT_ID, E.RELATIVE_FNO, E.BLOCK_ID"
            + " ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING), 0) CUM"
            + " FROM DBA_EXTENTS E"
            + " JOIN ALL_OBJECTS O ON O.OWNER = E.OWNER AND O.OBJECT_NAME = E.SEGMENT_NAME"
            + " AND DECODE(O.SUBOBJECT_NAME, E.PARTITION_NAME, 1, 0) = 1"
            + " AND O.OBJECT_TYPE = E.SEGMENT_TYPE AND O.DATA_OBJECT_ID IS NOT NULL"
            + " WHERE E.OWNER = ? AND E.SEGMENT_NAME = ?"
            + " AND E.SEGMENT_TYPE IN ('TABLE', 'TABLE PARTITION', 'TABLE SUBPARTITION')),"
            + " C AS (SELECT NVL(SUM(X.BLKS * X.BS), 0) TOTAL FROM X),"
            + " S AS (SELECT C.TOTAL, GREATEST(LEAST(GREATEST("
            + targetExpression
            + ", CAST(? AS NUMBER)), CAST(? AS NUMBER)), CEIL(C.TOTAL / CAST(? AS NUMBER)), 1)"
            + " CB FROM C),"
            + " B AS (SELECT X.OBJD, X.BIG, X.RFNO, X.BID, X.BLKS,"
            + " X.BID + TRUNC((CEIL(X.CUM / S.CB) * S.CB + K.I * S.CB - X.CUM) / X.BS) BLK,"
            + " CEIL(X.CUM / S.CB) * S.CB + K.I * S.CB POS"
            + " FROM X CROSS JOIN S"
            + " CROSS APPLY (SELECT LEVEL - 1 I FROM DUAL"
            + " CONNECT BY LEVEL <= CEIL(X.BLKS * X.BS / S.CB) + 1) K),"
            + " R AS (SELECT ROWIDTOCHAR(CASE WHEN B.BIG = 1"
            + " THEN DBMS_ROWID.ROWID_CREATE(1, B.OBJD, TRUNC(B.BLK / "
            + ROWID_BLOCKS_PER_FILE
            + "), MOD(B.BLK, "
            + ROWID_BLOCKS_PER_FILE
            + "), 0)"
            + " ELSE DBMS_ROWID.ROWID_CREATE(1, B.OBJD, B.RFNO, B.BLK, 0) END) RID, B.OBJD,"
            + " CASE WHEN B.BIG = 1 THEN B.BLK ELSE B.RFNO * "
            + ROWID_BLOCKS_PER_FILE
            + " + B.BLK END DBA"
            + " FROM B WHERE B.BLK < B.BID + B.BLKS AND B.POS > 0)"
            + " SELECT R.RID, S.TOTAL FROM S LEFT JOIN R ON 1 = 1 ORDER BY R.OBJD, R.DBA";
    String nonEmptyProbeSql =
        "SELECT 1 FROM "
            + quoteName(table.owner())
            + "."
            + quoteName(table.tableName())
            + " WHERE ROWNUM = 1";
    return PhysicalChunkBoundaryQuery.create(sql, bindValues.build(), nonEmptyProbeSql);
  }

  /**
   * Reads a ROWID range. Oracle runs ROWID range predicates as {@code TABLE ACCESS BY ROWID RANGE},
   * a scan of only the blocks in the range with multiblock reads.
   */
  @Override
  public String getPhysicalChunkReadQuery(String tableName, boolean hasStart, boolean hasEnd) {
    StringBuilder query = new StringBuilder("SELECT * FROM ").append(quote(tableName));
    if (hasStart) {
      query.append(" WHERE ROWID >= CHARTOROWID(?)");
    }
    if (hasEnd) {
      query.append(hasStart ? " AND" : " WHERE").append(" ROWID < CHARTOROWID(?)");
    }
    return query.toString();
  }

  /** Quotes a name exactly as stored in the data dictionary. */
  private static String quoteName(String name) {
    return "\"" + name.replace("\"", "\"\"") + "\"";
  }

  @Override
  public ImmutableList<String> discoverTables(
      javax.sql.DataSource dataSource, JdbcSchemaReference sourceSchemaReference)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    ImmutableList.Builder<String> tablesBuilder = ImmutableList.builder();
    try (Connection conn = dataSource.getConnection()) {
      DatabaseMetaData metaData = conn.getMetaData();
      String schemaPattern =
          sourceSchemaReference.namespace() != null
              ? sourceSchemaReference.namespace()
              : metaData.getUserName();
      try (ResultSet rs = metaData.getTables(null, schemaPattern, null, new String[] {"TABLE"})) {
        while (rs.next()) {
          String tableName = rs.getString("TABLE_NAME");
          // Safely bypass Oracle Recycle Bin objects natively
          if (tableName != null && tableName.startsWith("BIN$")) {
            continue;
          }
          tablesBuilder.add(tableName);
        }
      }
    } catch (SQLTransientConnectionException e) {
      LOGGER.warn(
          String.format(
              "Transient connection error while discovering tables for datasource=%s db=%s, cause=%s",
              dataSource, sourceSchemaReference, e));
      schemaDiscoveryErrors.inc();
      throw new RetriableSchemaDiscoveryException(e);
    } catch (SQLNonTransientConnectionException e) {
      LOGGER.error(
          String.format(
              "Non Transient connection error while discovering tables for datasource=%s db=%s, cause=%s",
              dataSource, sourceSchemaReference, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SQLException e) {
      LOGGER.error(
          String.format(
              "Sql exception while discovering tables for datasource=%s db=%s, cause=%s",
              dataSource, sourceSchemaReference, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SchemaDiscoveryException e) {
      LOGGER.error(
          String.format(
              "Schema discovery exception while discovering tables for datasource=%s db=%s, cause=%s",
              dataSource, sourceSchemaReference, e));
      schemaDiscoveryErrors.inc();
      throw e;
    }
    ImmutableList<String> tables = tablesBuilder.build();
    LOGGER.info("Discovered Oracle Tables: {}", tables);
    return tables;
  }

  @Override
  public ImmutableMap<String, ImmutableMap<String, SourceColumnType>> discoverTableSchema(
      javax.sql.DataSource dataSource,
      JdbcSchemaReference schemaReference,
      ImmutableList<String> tables)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    Map<String, ImmutableMap.Builder<String, SourceColumnType>> builders =
        tables.stream().collect(Collectors.toMap(t -> t, t -> ImmutableMap.builder()));

    try (Connection conn = dataSource.getConnection()) {
      DatabaseMetaData metaData = conn.getMetaData();
      String schemaPattern =
          schemaReference.namespace() != null
              ? schemaReference.namespace()
              : metaData.getUserName();
      for (String table : tables) {
        try (ResultSet rs = metaData.getColumns(null, schemaPattern, table, null)) {
          while (rs.next()) {
            String colName = rs.getString("COLUMN_NAME");
            String typeName = rs.getString("TYPE_NAME");
            if (typeName != null) {
              typeName = typeName.replaceAll("\\([0-9]+\\)", "");
            }
            long colSize = rs.getLong("COLUMN_SIZE");
            boolean hasColSize = !rs.wasNull();
            long decimalDigits = rs.getLong("DECIMAL_DIGITS");
            boolean hasDecimalDigits = !rs.wasNull();

            Long[] mods;
            if (hasColSize && hasDecimalDigits) {
              mods = new Long[] {colSize, decimalDigits};
            } else if (hasColSize) {
              mods = new Long[] {colSize};
            } else if (hasDecimalDigits) {
              mods = new Long[] {decimalDigits};
            } else {
              mods = new Long[] {};
            }

            SourceColumnType record = new SourceColumnType(typeName, mods, null);
            builders.get(table).put(colName, record);
          }
        }
        LOGGER.info("Discovered Table Schema for {}: {}", table, builders.get(table).build());
      }
    } catch (SQLTransientConnectionException e) {
      LOGGER.warn(
          String.format(
              "Transient connection error while discovering table schema for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, schemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new RetriableSchemaDiscoveryException(e);
    } catch (SQLNonTransientConnectionException e) {
      LOGGER.error(
          String.format(
              "Non Transient connection error while discovering table schema for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, schemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SQLException e) {
      LOGGER.error(
          String.format(
              "Sql exception while discovering table schema for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, schemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SchemaDiscoveryException e) {
      LOGGER.error(
          String.format(
              "Schema discovery exception while discovering table schema for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, schemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw e;
    }
    ImmutableMap.Builder<String, ImmutableMap<String, SourceColumnType>> result =
        ImmutableMap.builder();
    builders.forEach((k, v) -> result.put(k, v.build()));
    return result.build();
  }

  @Override
  public ImmutableMap<String, ImmutableList<SourceColumnIndexInfo>> discoverTableIndexes(
      javax.sql.DataSource dataSource,
      JdbcSchemaReference sourceSchemaReference,
      ImmutableList<String> tables)
      throws SchemaDiscoveryException, RetriableSchemaDiscoveryException {
    Map<String, ImmutableList.Builder<SourceColumnIndexInfo>> builders =
        tables.stream().collect(Collectors.toMap(t -> t, t -> ImmutableList.builder()));

    try (Connection conn = dataSource.getConnection()) {
      DatabaseMetaData metaData = conn.getMetaData();
      String schemaPattern =
          sourceSchemaReference.namespace() != null
              ? sourceSchemaReference.namespace()
              : metaData.getUserName();
      for (String table : tables) {
        try (ResultSet rs = metaData.getPrimaryKeys(null, schemaPattern, table)) {
          while (rs.next()) {
            String colName = rs.getString("COLUMN_NAME");
            String pkName = rs.getString("PK_NAME");
            long seq = rs.getShort("KEY_SEQ");

            SourceColumnIndexInfo.IndexType type = SourceColumnIndexInfo.IndexType.OTHER;
            String columnTypeName = "";
            int stringMaxLength = 0;
            int numericScale = 0;
            try (ResultSet crs = metaData.getColumns(null, schemaPattern, table, colName)) {
              if (crs.next()) {
                String typeName = crs.getString("TYPE_NAME");
                if (typeName != null) {
                  columnTypeName = typeName.replaceAll("\\([0-9]+\\)", "");
                  String typeNameUpper = typeName.toUpperCase();
                  if (typeNameUpper.contains("CHAR") || typeNameUpper.contains("CLOB")) {
                    type = SourceColumnIndexInfo.IndexType.STRING;
                    stringMaxLength = crs.getInt("COLUMN_SIZE");
                  } else if ((typeNameUpper.contains("INT") && !typeNameUpper.contains("INTERVAL"))
                      || typeNameUpper.contains("NUM")
                      || typeNameUpper.contains("DEC")) {
                    type = SourceColumnIndexInfo.IndexType.DECIMAL;
                    int decimalDigits = crs.getInt("DECIMAL_DIGITS");
                    // Oracle JDBC returns -127 or NULL for unconstrained NUMBER columns.
                    numericScale =
                        (!crs.wasNull() && decimalDigits != UNCONSTRAINED_NUMBER_SCALE)
                            ? decimalDigits
                            : 0;
                  } else if (typeNameUpper.contains("DATE") || typeNameUpper.contains("TIME")) {
                    type = SourceColumnIndexInfo.IndexType.TIME_STAMP;
                  }
                }
              }
            }

            SourceColumnIndexInfo.Builder infoBuilder =
                SourceColumnIndexInfo.builder()
                    .setColumnName(colName)
                    .setIsPrimary(true)
                    .setIsUnique(true)
                    .setOrdinalPosition(seq)
                    .setIndexName(pkName != null ? pkName : "PRIMARY")
                    .setIndexType(type)
                    .setColumnTypeName(columnTypeName);

            if (type == SourceColumnIndexInfo.IndexType.DECIMAL) {
              infoBuilder.setNumericScale(numericScale);
            }

            if (type == SourceColumnIndexInfo.IndexType.STRING) {
              CollationReference emptyCollation =
                  CollationReference.builder()
                      .setDbCharacterSet("UTF8")
                      .setDbCollation("UTF8_BIN")
                      .setPadSpace(false)
                      .build();
              infoBuilder.setCollationReference(emptyCollation);
              infoBuilder.setStringMaxLength(stringMaxLength);
            }

            builders.get(table).add(infoBuilder.build());
          }
        }
      }
    } catch (SQLTransientConnectionException e) {
      LOGGER.warn(
          String.format(
              "Transient connection error while discovering table indexes for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, sourceSchemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new RetriableSchemaDiscoveryException(e);
    } catch (SQLNonTransientConnectionException e) {
      LOGGER.error(
          String.format(
              "Non Transient connection error while discovering table indexes for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, sourceSchemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SQLException e) {
      LOGGER.error(
          String.format(
              "Sql exception while discovering table indexes for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, sourceSchemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw new SchemaDiscoveryException(e);
    } catch (SchemaDiscoveryException e) {
      LOGGER.error(
          String.format(
              "Schema discovery exception while discovering table indexes for datasource=%s db=%s tables=%s, cause=%s",
              dataSource, sourceSchemaReference, tables, e));
      schemaDiscoveryErrors.inc();
      throw e;
    }

    ImmutableMap.Builder<String, ImmutableList<SourceColumnIndexInfo>> result =
        ImmutableMap.builder();
    builders.forEach((k, v) -> result.put(k, v.build()));
    return result.build();
  }
}
