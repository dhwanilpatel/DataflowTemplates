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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link PhysicalChunkTarget}. */
@RunWith(JUnit4.class)
public class PhysicalChunkTargetTest {

  private static final long MB = 1024L * 1024;
  private static final long TB = 1024L * 1024 * MB;

  @Test
  public void testDefaults() {
    PhysicalChunkTarget target = PhysicalChunkTarget.withNumPartitions(null);

    assertThat(target.targetChunkBytes()).isEqualTo(32 * MB);
    assertThat(target.minChunkBytes()).isEqualTo(MB);
    assertThat(target.maxChunkBytes()).isEqualTo(256 * MB);
    assertThat(target.maxChunks()).isEqualTo(500_000L);
    assertThat(target.numPartitions()).isNull();
  }

  @Test
  public void testNonPositiveNumPartitionsIsUnset() {
    assertThat(PhysicalChunkTarget.withNumPartitions(0L).numPartitions()).isNull();
    assertThat(PhysicalChunkTarget.withNumPartitions(-1L).numPartitions()).isNull();
    assertThat(PhysicalChunkTarget.withNumPartitions(7L).numPartitions()).isEqualTo(7L);
  }

  @Test
  public void testChunkBytes_defaultTarget() {
    PhysicalChunkTarget target = PhysicalChunkTarget.withNumPartitions(null);

    // Small and empty tables keep the default chunk size (a table under 32 MB is one chunk).
    assertThat(target.chunkBytes(0L)).isEqualTo(32 * MB);
    assertThat(target.chunkBytes(10 * MB)).isEqualTo(32 * MB);
    // Up to about 16 TB, the default chunk size gives at most 500,000 chunks.
    assertThat(target.chunkBytes(10 * TB)).isEqualTo(32 * MB);
  }

  @Test
  public void testChunkBytes_capGrowsChunksOfLargeTables() {
    PhysicalChunkTarget target = PhysicalChunkTarget.withNumPartitions(null);

    long chunkBytes = target.chunkBytes(20 * TB);

    // 20 TB / 500,000, about 42 MB.
    assertThat(chunkBytes).isEqualTo((20 * TB + 499_999) / 500_000);
    assertThat((20 * TB + chunkBytes - 1) / chunkBytes).isAtMost(500_000L);
  }

  @Test
  public void testChunkBytes_capWinsOverMaxChunkSize() {
    PhysicalChunkTarget target = PhysicalChunkTarget.withNumPartitions(null);

    long chunkBytes = target.chunkBytes(200 * TB);

    assertThat(chunkBytes).isGreaterThan(256 * MB);
    assertThat((200 * TB + chunkBytes - 1) / chunkBytes).isAtMost(500_000L);
  }

  @Test
  public void testChunkBytes_numPartitionsIsAHintWithinLimits() {
    // 10 GB in 40 partitions: 256 MB chunks.
    assertThat(PhysicalChunkTarget.withNumPartitions(40L).chunkBytes(10L * 1024 * MB))
        .isEqualTo(256 * MB);
    // 1 TB in 10 partitions would be 100 GB chunks: kept at the 256 MB maximum.
    assertThat(PhysicalChunkTarget.withNumPartitions(10L).chunkBytes(TB)).isEqualTo(256 * MB);
    // 10 MB in 1,000 partitions would be 10 KB chunks: kept at the 1 MB minimum.
    assertThat(PhysicalChunkTarget.withNumPartitions(1000L).chunkBytes(10 * MB)).isEqualTo(MB);
    // 1 GB in 64 partitions: 16 MB chunks.
    assertThat(PhysicalChunkTarget.withNumPartitions(64L).chunkBytes(1024 * MB)).isEqualTo(16 * MB);
  }

  @Test
  public void testBuilderValidation() {
    assertThrows(
        IllegalStateException.class,
        () -> PhysicalChunkTarget.builder().setMinChunkBytes(0L).build());
    assertThrows(
        IllegalStateException.class,
        () -> PhysicalChunkTarget.builder().setTargetChunkBytes(512 * MB).build());
    assertThrows(
        IllegalStateException.class,
        () -> PhysicalChunkTarget.builder().setMinChunkBytes(64 * MB).build());
    assertThrows(
        IllegalStateException.class, () -> PhysicalChunkTarget.builder().setMaxChunks(0L).build());
    assertThrows(
        IllegalStateException.class,
        () -> PhysicalChunkTarget.builder().setNumPartitions(0L).build());
  }
}
