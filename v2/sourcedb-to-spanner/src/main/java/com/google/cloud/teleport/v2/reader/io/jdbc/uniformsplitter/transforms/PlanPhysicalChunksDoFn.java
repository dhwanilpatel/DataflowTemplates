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

import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.DataSourceProvider;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.UniformSplitterDBAdapter;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.PhysicalChunkBoundaryQuery;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.Range;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableIdentifier;
import com.google.cloud.teleport.v2.reader.io.jdbc.uniformsplitter.range.TableSplitSpecification;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.Serializable;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import javax.annotation.Nullable;
import javax.sql.DataSource;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Plans the physical chunks of a table from its layout and emits one {@link Range} per chunk.
 *
 * <p>The dialect adapter supplies the queries ({@link
 * UniformSplitterDBAdapter#getPhysicalChunkBoundaryQuery}); this DoFn runs them. Split points are
 * streamed: only the previous split point is kept in memory, so a table can have hundreds of
 * thousands of chunks. Chunks are emitted as {@code [null, b1), [b1, b2), ..., [bn, null)}, so
 * every row belongs to exactly one chunk, including rows added after planning.
 *
 * <p>Transient and connection errors are rethrown so that Beam retries the table. If the layout
 * shows no storage for a table that has rows, planning fails rather than reading the table as a
 * single chunk.
 */
final class PlanPhysicalChunksDoFn extends DoFn<TableIdentifier, Range> implements Serializable {

  private static final Logger logger = LoggerFactory.getLogger(PlanPhysicalChunksDoFn.class);

  /** Rows fetched per round trip while streaming split points. */
  @VisibleForTesting static final int FETCH_SIZE = 10_000;

  private final DataSourceProvider dataSourceProvider;
  private final UniformSplitterDBAdapter dbAdapter;
  private final ImmutableMap<TableIdentifier, TableSplitSpecification> specifications;

  private final Counter tablesPlanned =
      Metrics.counter(PlanPhysicalChunksDoFn.class, "physical_chunk_tables_planned");
  private final Counter chunksPlanned =
      Metrics.counter(PlanPhysicalChunksDoFn.class, "physical_chunks_planned");
  private final Counter planningErrors =
      Metrics.counter(PlanPhysicalChunksDoFn.class, "physical_chunk_planning_errors");

  private transient DataSourceManager dataSourceManager;

  PlanPhysicalChunksDoFn(
      DataSourceProvider dataSourceProvider,
      UniformSplitterDBAdapter dbAdapter,
      ImmutableList<TableSplitSpecification> tableSplitSpecifications) {
    this.dataSourceProvider = dataSourceProvider;
    this.dbAdapter = dbAdapter;
    this.specifications =
        tableSplitSpecifications.stream()
            .peek(
                spec ->
                    Preconditions.checkArgument(
                        spec.isPhysicalChunk(),
                        "Table %s is not read by physical chunks",
                        spec.tableIdentifier()))
            .collect(
                ImmutableMap.toImmutableMap(
                    TableSplitSpecification::tableIdentifier, spec -> spec));
  }

  @StartBundle
  public void startBundle() {
    this.dataSourceManager =
        DataSourceManagerImpl.builder().setDataSourceProvider(dataSourceProvider).build();
  }

  @FinishBundle
  public void finishBundle() {
    closeDataSourceManager();
  }

  @Teardown
  public void tearDown() {
    closeDataSourceManager();
  }

  private void closeDataSourceManager() {
    if (dataSourceManager != null) {
      dataSourceManager.closeAll();
      dataSourceManager = null;
    }
  }

  @ProcessElement
  public void processElement(@Element TableIdentifier tableIdentifier, OutputReceiver<Range> out)
      throws SQLException {
    TableSplitSpecification spec = specifications.get(tableIdentifier);
    Preconditions.checkState(
        spec != null, "Got unknown table %s for physical chunk planning", tableIdentifier);
    PhysicalChunkBoundaryQuery query =
        dbAdapter.getPhysicalChunkBoundaryQuery(
            spec.physicalChunkTable(), spec.physicalChunkTarget());
    DataSource dataSource = dataSourceManager.getDatasource(tableIdentifier.dataSourceId());
    long startMillis = System.currentTimeMillis();
    try (Connection connection = dataSource.getConnection()) {
      long chunks = planChunks(connection, tableIdentifier, query, out::output);
      tablesPlanned.inc();
      chunksPlanned.inc(chunks);
      if (chunks > spec.physicalChunkTarget().maxChunks()) {
        logger.warn(
            "RWUPT: planned {} physical chunks for table {}, more than the cap of {}.",
            chunks,
            tableIdentifier,
            spec.physicalChunkTarget().maxChunks());
      }
      logger.info(
          "RWUPT: planned {} physical chunks for table {} in {} ms.",
          chunks,
          tableIdentifier,
          System.currentTimeMillis() - startMillis);
    } catch (SQLException e) {
      planningErrors.inc();
      if (isRetriable(e)) {
        logger.warn(
            "RWUPT: transient error planning physical chunks for table {}; retrying. Cause: {}",
            tableIdentifier,
            e.toString());
        throw e;
      }
      logger.error(
          "RWUPT: could not plan physical chunks for table {}. Query: {}",
          tableIdentifier,
          query.sql(),
          e);
      throw new IllegalStateException(
          "Could not plan physical chunks for table " + tableIdentifier, e);
    }
  }

  /** Receives planned chunks. */
  @VisibleForTesting
  interface ChunkReceiver {
    void accept(Range chunk);
  }

  /**
   * Runs the boundary query and emits the table's chunks.
   *
   * @return number of chunks emitted.
   */
  @VisibleForTesting
  static long planChunks(
      Connection connection,
      TableIdentifier tableIdentifier,
      PhysicalChunkBoundaryQuery query,
      ChunkReceiver receiver)
      throws SQLException {
    long index = 0;
    @Nullable String start = null;
    @Nullable Long totalBytes = null;
    try (PreparedStatement statement =
        connection.prepareStatement(
            query.sql(), ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
      statement.setFetchSize(FETCH_SIZE);
      for (int i = 0; i < query.bindValues().size(); i++) {
        statement.setObject(i + 1, query.bindValues().get(i));
      }
      try (ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next()) {
          if (totalBytes == null) {
            long total = resultSet.getLong(2);
            totalBytes = resultSet.wasNull() ? 0L : total;
          }
          String splitPoint = resultSet.getString(1);
          if (splitPoint == null || splitPoint.equals(start)) {
            continue;
          }
          receiver.accept(Range.forPhysicalChunk(tableIdentifier, start, splitPoint, index++));
          start = splitPoint;
        }
      }
    }
    if (totalBytes == null || totalBytes <= 0) {
      Preconditions.checkState(
          index == 0,
          "Layout of table %s returned split points but no storage size",
          tableIdentifier);
      checkTableIsEmpty(connection, tableIdentifier, query);
    }
    receiver.accept(Range.forPhysicalChunk(tableIdentifier, start, null, index++));
    return index;
  }

  /**
   * The layout shows no storage for the table. Accept that only if the table has no rows: otherwise
   * the layout was probably read for the wrong object, and reading the table as one chunk could
   * take hours.
   */
  private static void checkTableIsEmpty(
      Connection connection, TableIdentifier tableIdentifier, PhysicalChunkBoundaryQuery query)
      throws SQLException {
    try (PreparedStatement statement = connection.prepareStatement(query.nonEmptyProbeSql());
        ResultSet resultSet = statement.executeQuery()) {
      if (resultSet.next()) {
        throw new IllegalStateException(
            String.format(
                "The layout of table %s shows no storage, but the table has rows. Not reading it"
                    + " as a single chunk.",
                tableIdentifier));
      }
    }
  }

  @VisibleForTesting
  static boolean isRetriable(SQLException e) {
    return e instanceof SQLTransientException || e instanceof SQLRecoverableException;
  }
}
