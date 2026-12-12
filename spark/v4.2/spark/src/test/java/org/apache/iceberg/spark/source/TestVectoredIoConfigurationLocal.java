/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.spark.source;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.Files;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.hadoop.HadoopConfigurable;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.FileRange;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.RangeReadable;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkCatalog;
import org.apache.iceberg.spark.SparkExecutorCache;
import org.apache.iceberg.spark.SparkSQLProperties;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.SerializableSupplier;
import org.apache.parquet.hadoop.ParquetInputFormat;
import org.apache.spark.sql.DataFrameReader;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestVectoredIoConfigurationLocal {
  private static final String VECTORED_IO = ParquetInputFormat.HADOOP_VECTORED_IO_ENABLED;
  private static final String TABLE = ".db.rows";
  private static final String ENABLED_CATALOG = "vectored_enabled";
  private static final String DISABLED_CATALOG = "vectored_disabled";
  private static final String GLOBAL_CATALOG = "vectored_global";
  private static final String DELETE_FILE_NAME = "position-delete.parquet";
  private static final AtomicInteger VECTORED_CALLS = new AtomicInteger();
  private static final AtomicReference<String> FILE_IO_SETTING = new AtomicReference<>();
  private static final AtomicReference<String> TRACKED_SUFFIX = new AtomicReference<>();

  @ParameterizedTest(name = "Hadoop-compatible input = {0}")
  @ValueSource(booleans = {false, true})
  void parquetReadPropertyControlsVectoredReads(boolean hadoop, @TempDir Path temp)
      throws IOException {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "payload", Types.StringType.get()));
    String path = temp.resolve("rows.parquet").toString();
    Record row = GenericRecord.create(schema);
    row.setField("id", 1);
    row.setField("payload", "x".repeat(2 * 1024 * 1024));
    try (FileAppender<Record> writer =
        Parquet.write(Files.localOutput(path))
            .schema(schema)
            .createWriterFunc(GenericParquetWriter::create)
            .set(TableProperties.PARQUET_COMPRESSION, "uncompressed")
            .build()) {
      writer.add(row);
    }

    Configuration config = new Configuration(false);
    InputFile input =
        hadoop
            ? new HadoopTrackingInputFile(path, config)
            : new TrackingInputFile(path, () -> null);
    assertThat(input.getLength()).isGreaterThan(1024L * 1024);
    Schema projection = schema.select("id");
    VECTORED_CALLS.set(0);
    readParquetId(input, projection, null);
    assertThat(VECTORED_CALLS.get()).as("default vectored reads").isPositive();
    VECTORED_CALLS.set(0);
    readParquetId(input, projection, "false");
    assertThat(VECTORED_CALLS.get()).as("vectored reads with explicit false").isZero();

    if (hadoop) {
      config.setBoolean(VECTORED_IO, false);
      readParquetId(input, projection, null);
      assertThat(VECTORED_CALLS.get()).as("vectored reads with Hadoop false").isZero();
      readParquetId(input, projection, "true");
      assertThat(VECTORED_CALLS.get()).as("read property overrides Hadoop false").isPositive();
    }
  }

  private static void readParquetId(InputFile input, Schema projection, String vectoredIo)
      throws IOException {
    Parquet.ReadBuilder builder =
        Parquet.read(input)
            .project(projection)
            .createReaderFunc(
                fileSchema -> GenericParquetReaders.buildReader(projection, fileSchema));
    if (vectoredIo != null) {
      builder.set(VECTORED_IO, vectoredIo);
    }

    try (CloseableIterable<Record> records = builder.build()) {
      assertThat(records).extracting(record -> record.getField("id")).containsExactly(1);
    }
  }

  @Test
  void scanEqualityIncludesVectoredReadSetting(@TempDir Path temp) throws Exception {
    SparkSession spark = newSparkSession(temp);
    try {
      Table table = Spark3Util.loadIcebergTable(spark, writeTable(spark));
      CaseInsensitiveStringMap enabled = new CaseInsensitiveStringMap(Map.of(VECTORED_IO, "true"));
      CaseInsensitiveStringMap disabled =
          new CaseInsensitiveStringMap(Map.of(VECTORED_IO, "false"));
      Scan scan = new SparkScanBuilder(spark, table, disabled).build();
      Scan sameScan = new SparkScanBuilder(spark, table, disabled).build();
      Scan otherScan = new SparkScanBuilder(spark, table, enabled).build();
      Batch batch = scan.toBatch();
      Batch sameBatch = sameScan.toBatch();
      Batch otherBatch = otherScan.toBatch();
      assertThat(scan).isEqualTo(sameScan).hasSameHashCodeAs(sameScan);
      assertThat(batch).isEqualTo(sameBatch).hasSameHashCodeAs(sameBatch);
      assertThat(List.of(scan, batch)).doesNotContain(otherScan, otherBatch);
    } finally {
      spark.stop();
    }
  }

  @ParameterizedTest(name = "batch reader enabled = {0}")
  @ValueSource(booleans = {false, true})
  void hadoopSettingControlsVectoredReads(boolean batchReader, @TempDir Path temp) {
    SparkSession spark = newSparkSession(temp);
    try {
      writeTable(spark);

      ReadResult enabled = read(spark, ENABLED_CATALOG, batchReader, null);
      ReadResult disabled = read(spark, DISABLED_CATALOG, batchReader, null);
      ReadResult global = read(spark, GLOBAL_CATALOG, batchReader, null);
      ReadResult override = read(spark, DISABLED_CATALOG, batchReader, true);
      assertThat(enabled.setting()).isEqualTo("true");
      assertThat(disabled.setting()).isEqualTo("false");
      assertThat(global.setting()).isEqualTo("false");
      assertThat(override.setting()).isEqualTo("false");
      assertThat(enabled.rows()).containsExactly(RowFactory.create("two"));
      assertThat(disabled.rows()).isEqualTo(enabled.rows());
      assertThat(global.rows()).isEqualTo(enabled.rows());
      assertThat(override.rows()).isEqualTo(enabled.rows());
      assertThat(enabled.calls()).as("vectored reads with explicit true").isPositive();
      assertThat(disabled.calls()).as("vectored reads with explicit false").isZero();
      assertThat(global.calls()).as("vectored reads with Spark Hadoop default false").isZero();
      assertThat(override.calls()).as("vectored reads with scan option true").isPositive();
    } finally {
      spark.stop();
    }
  }

  @ParameterizedTest(name = "delete cache enabled = {0}")
  @ValueSource(booleans = {false, true})
  void positionDeleteReadsUseCatalogConfiguration(boolean cache, @TempDir Path temp)
      throws Exception {
    SparkSession spark = newSparkSession(temp);
    try {
      String tableName = writeTable(spark);
      spark.conf().set(SparkSQLProperties.EXECUTOR_CACHE_DELETE_FILES_ENABLED, cache);
      Row data = spark.sql("SELECT _file, _pos FROM " + tableName + " WHERE id = 3").first();
      Table table = Spark3Util.loadIcebergTable(spark, tableName);
      appendPositionDelete(table, data);
      spark.catalog().refreshTable(tableName);

      TRACKED_SUFFIX.set(DELETE_FILE_NAME);
      for (String catalog : List.of(ENABLED_CATALOG, DISABLED_CATALOG)) {
        String alias = catalog + TABLE;
        boolean enabled = catalog.equals(ENABLED_CATALOG);
        SparkExecutorCache executorCache = SparkExecutorCache.get();
        if (executorCache != null) {
          executorCache.invalidate(Spark3Util.loadIcebergTable(spark, alias).name());
        }
        assertScan(spark.sql("SELECT id FROM " + alias), enabled, 1, 2);
        assertScan(
            spark.sql("SELECT CAST(pos AS INT) FROM " + alias + ".position_deletes"),
            enabled,
            (int) data.getLong(1));
      }
    } finally {
      TRACKED_SUFFIX.set(null);
      spark.stop();
    }
  }

  @ParameterizedTest(name = "vectored reads enabled for rewrite = {0}")
  @ValueSource(booleans = {false, true})
  void rewritingPreviousPositionDeletesUsesCatalogConfiguration(boolean enabled, @TempDir Path temp)
      throws Exception {
    SparkSession spark = newSparkSession(temp);
    try {
      String tableName = writeTable(spark);
      Table table = Spark3Util.loadIcebergTable(spark, tableName);
      table
          .updateProperties()
          .set(TableProperties.DELETE_MODE, "merge-on-read")
          .set(TableProperties.DELETE_GRANULARITY, "file")
          .commit();
      Row data = spark.sql("SELECT _file, _pos FROM " + tableName + " WHERE id = 3").first();
      DeleteFile previous = appendPositionDelete(table, data);
      assertThat(ContentFileUtil.isFileScoped(previous)).isTrue();
      String alias = (enabled ? ENABLED_CATALOG : DISABLED_CATALOG) + TABLE;
      spark.catalog().refreshTable(alias);

      TRACKED_SUFFIX.set(DELETE_FILE_NAME);
      VECTORED_CALLS.set(0);
      spark.sql("DELETE FROM " + alias + " WHERE id = 2").collectAsList();
      int previousDeleteReads = VECTORED_CALLS.get();

      List<Row> deleteFiles =
          spark
              .sql("SELECT file_path, record_count FROM " + alias + ".delete_files")
              .collectAsList();
      assertThat(deleteFiles).hasSize(1);
      assertThat(deleteFiles.get(0).getString(0)).isNotEqualTo(previous.location());
      assertThat(deleteFiles.get(0).getLong(1)).isEqualTo(2);
      assertThat(spark.sql("SELECT id FROM " + alias).collectAsList())
          .containsExactly(RowFactory.create(1));
      if (enabled) {
        assertThat(previousDeleteReads)
            .as("vectored reads of the previous delete file")
            .isPositive();
      } else {
        assertThat(previousDeleteReads).as("vectored reads of the previous delete file").isZero();
      }
    } finally {
      TRACKED_SUFFIX.set(null);
      spark.stop();
    }
  }

  @ParameterizedTest(name = "catalog setting = {0}, option = {1}")
  @CsvSource({"false, ", "true, ", "true, false", "false, true"})
  void rewritePositionDeletesProcedureUsesCatalogConfiguration(
      boolean catalogSetting, Boolean readOption, @TempDir Path temp) throws Exception {
    SparkSession spark = newSparkSession(temp, !catalogSetting);
    try {
      String tableName = writeTable(spark);
      Table table = Spark3Util.loadIcebergTable(spark, tableName);
      Row data = spark.sql("SELECT _file, _pos FROM " + tableName + " WHERE id = 3").first();
      DeleteFile previous = appendPositionDelete(table, data);
      String catalog = catalogSetting ? ENABLED_CATALOG : DISABLED_CATALOG;
      String alias = catalog + TABLE;
      spark.catalog().refreshTable(alias);

      TRACKED_SUFFIX.set(DELETE_FILE_NAME);
      VECTORED_CALLS.set(0);
      String options = "'rewrite-all', 'true'";
      if (readOption != null) {
        options += ", '" + VECTORED_IO + "', '" + readOption + "'";
      }

      Row rewritten =
          spark
              .sql(
                  "CALL "
                      + catalog
                      + ".system.rewrite_position_delete_files("
                      + "table => 'db.rows', options => map("
                      + options
                      + "))")
              .first();
      int previousDeleteReads = VECTORED_CALLS.get();

      assertThat(rewritten.getInt(0)).as("rewritten delete files").isEqualTo(1);
      assertThat(rewritten.getInt(1)).as("added delete files").isEqualTo(1);
      List<Row> files =
          spark.sql("SELECT file_path FROM " + alias + ".delete_files").collectAsList();
      assertThat(files).hasSize(1);
      assertThat(files.get(0).getString(0)).isNotEqualTo(previous.location());
      assertThat(spark.sql("SELECT id FROM " + alias).collectAsList())
          .containsExactlyInAnyOrder(RowFactory.create(1), RowFactory.create(2));
      boolean enabled = readOption != null ? readOption : catalogSetting;
      if (enabled) {
        assertThat(previousDeleteReads).as("vectored reads during rewrite procedure").isPositive();
      } else {
        assertThat(previousDeleteReads).as("vectored reads during rewrite procedure").isZero();
      }
    } finally {
      TRACKED_SUFFIX.set(null);
      spark.stop();
    }
  }

  private static DeleteFile appendPositionDelete(Table table, Row data) throws IOException {
    String deletePath = table.location() + "/data/" + DELETE_FILE_NAME;
    PositionDeleteWriter<Void> writer =
        Parquet.writeDeletes(table.io().newOutputFile(deletePath))
            .withSpec(table.spec())
            .metricsConfig(MetricsConfig.forPositionDelete())
            // Keep the fixture above the eager-read threshold without adding fake deletes.
            .meta("fixture-padding", "x".repeat(2 * 1024 * 1024))
            .buildPositionWriter();
    try (writer) {
      writer.write(PositionDelete.<Void>create().set(data.getString(0), data.getLong(1)));
    }
    DeleteFile delete = writer.toDeleteFile();
    assertThat(delete.fileSizeInBytes()).isGreaterThan(1024L * 1024);
    table.newRowDelta().addDeletes(delete).commit();
    return delete;
  }

  @Test
  void changelogAndStreamingUseCatalogConfiguration(@TempDir Path temp) throws Exception {
    SparkSession spark = newSparkSession(temp);
    try {
      writeTable(spark);
      for (String catalog : List.of(ENABLED_CATALOG, DISABLED_CATALOG)) {
        String alias = catalog + TABLE;
        boolean enabled = catalog.equals(ENABLED_CATALOG);
        assertScan(spark.sql("SELECT id FROM " + alias + ".changes"), enabled, 1, 2, 3);

        VECTORED_CALLS.set(0);
        String queryName = catalog + "_stream";
        StreamingQuery query =
            spark
                .readStream()
                .format("iceberg")
                .load(alias)
                .select("id")
                .writeStream()
                .format("memory")
                .queryName(queryName)
                .option("checkpointLocation", temp.resolve(queryName).toString())
                .trigger(Trigger.AvailableNow())
                .start();
        try {
          assertThat(query.awaitTermination(60_000)).isTrue();
          assertThat(spark.table(queryName).collectAsList())
              .extracting(row -> row.getInt(0))
              .containsExactlyInAnyOrder(1, 2, 3);
          assertVectoredCalls(enabled);
        } finally {
          if (query.isActive()) {
            query.stop();
          }
        }
      }
    } finally {
      spark.stop();
    }
  }

  private static void assertScan(Dataset<Row> query, boolean enabled, Integer... expected) {
    VECTORED_CALLS.set(0);
    assertThat(query.collectAsList())
        .extracting(row -> row.getInt(0))
        .containsExactlyInAnyOrder(expected);
    assertVectoredCalls(enabled);
  }

  private static void assertVectoredCalls(boolean enabled) {
    if (enabled) {
      assertThat(VECTORED_CALLS.get()).as("vectored reads with catalog enabled").isPositive();
    } else {
      assertThat(VECTORED_CALLS.get()).as("vectored reads with catalog disabled").isZero();
    }
  }

  private static SparkSession newSparkSession(Path warehouse) {
    return newSparkSession(warehouse, false);
  }

  private static SparkSession newSparkSession(Path warehouse, boolean vectoredIo) {
    SparkSession.Builder builder =
        SparkSession.builder()
            .master("local[1]")
            .appName("Iceberg vectored I/O configuration")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.hadoop." + VECTORED_IO, Boolean.toString(vectoredIo))
            .config("spark.sql.shuffle.partitions", "1");
    configureCatalog(builder, ENABLED_CATALOG, warehouse, true);
    configureCatalog(builder, DISABLED_CATALOG, warehouse, false);
    configureCatalog(builder, GLOBAL_CATALOG, warehouse, null);
    return builder.getOrCreate();
  }

  private static String writeTable(SparkSession spark) {
    String table = ENABLED_CATALOG + TABLE;
    spark.sql("CREATE NAMESPACE " + ENABLED_CATALOG + ".db");
    spark.sql(
        "CREATE TABLE "
            + table
            + " (id INT, value STRING) USING iceberg "
            + "TBLPROPERTIES ('format-version' = '2', 'write.format.default' = 'parquet', "
            + "'write.parquet.compression-codec' = 'uncompressed')");
    // Keep the file above the eager-read threshold so Parquet uses the tracked stream.
    spark.sql("INSERT INTO " + table + " VALUES (1, 'one'), (2, 'two'), (3, repeat('x', 2097152))");
    List<Row> sizes =
        spark.sql("SELECT file_size_in_bytes FROM " + table + ".files").collectAsList();
    assertThat(sizes).hasSize(1);
    assertThat(sizes.get(0).getLong(0)).isGreaterThan(1024L * 1024);
    return table;
  }

  private static void configureCatalog(
      SparkSession.Builder builder, String catalog, Path warehouse, Boolean enabled) {
    String prefix = "spark.sql.catalog." + catalog;
    builder
        .config(prefix, SparkCatalog.class.getName())
        .config(prefix + ".type", "hadoop")
        .config(prefix + ".warehouse", warehouse.toUri().toString())
        .config(prefix + ".io-impl", TrackingFileIO.class.getName());
    if (enabled != null) {
      builder.config(prefix + ".hadoop." + VECTORED_IO, enabled.toString());
    }
  }

  private static ReadResult read(
      SparkSession spark, String catalog, boolean batchReader, Boolean explicit) {
    VECTORED_CALLS.set(0);
    FILE_IO_SETTING.set(null);
    DataFrameReader reader =
        spark.read().option("vectorization-enabled", Boolean.toString(batchReader));
    if (explicit != null) {
      reader.option(VECTORED_IO, explicit.toString());
    }
    Dataset<Row> query = reader.table(catalog + TABLE).where("id = 2").select("value");
    String plan = query.queryExecution().executedPlan().toString();
    assertThat(plan.contains("ColumnarToRow")).as("columnar Spark scan").isEqualTo(batchReader);
    List<Row> rows = query.collectAsList();
    return new ReadResult(rows, VECTORED_CALLS.get(), FILE_IO_SETTING.get());
  }

  private record ReadResult(List<Row> rows, int calls, String setting) {}

  public static class TrackingFileIO extends HadoopFileIO {
    @Override
    public InputFile newInputFile(String path) {
      if (!path.endsWith(".parquet")) {
        return super.newInputFile(path);
      }

      return new TrackingInputFile(path, () -> getConf().get(VECTORED_IO));
    }

    @Override
    public InputFile newInputFile(String path, long length) {
      if (!path.endsWith(".parquet")) {
        return super.newInputFile(path, length);
      }

      return new TrackingInputFile(path, () -> getConf().get(VECTORED_IO));
    }
  }

  private static class TrackingInputFile implements InputFile {
    private final InputFile input;
    private final Supplier<String> setting;

    TrackingInputFile(String path, Supplier<String> setting) {
      this.input = Files.localInput(path);
      this.setting = setting;
    }

    @Override
    public long getLength() {
      return input.getLength();
    }

    @Override
    public SeekableInputStream newStream() {
      FILE_IO_SETTING.set(setting.get());
      return new TrackingStream(input);
    }

    @Override
    public String location() {
      return input.location();
    }

    @Override
    public boolean exists() {
      return input.exists();
    }
  }

  private static class HadoopTrackingInputFile extends TrackingInputFile
      implements HadoopConfigurable {
    private SerializableSupplier<Configuration> config;

    HadoopTrackingInputFile(String path, Configuration config) {
      super(path, () -> config.get(VECTORED_IO));
      this.config = () -> config;
    }

    @Override
    public Configuration getConf() {
      return config.get();
    }

    @Override
    public void serializeConfWith(
        Function<Configuration, SerializableSupplier<Configuration>> serializer) {
      this.config = serializer.apply(getConf());
    }
  }

  private static class TrackingStream extends SeekableInputStream implements RangeReadable {
    private final InputFile input;
    private final SeekableInputStream stream;

    TrackingStream(InputFile input) {
      this.input = input;
      this.stream = input.newStream();
    }

    @Override
    public long getPos() throws IOException {
      return stream.getPos();
    }

    @Override
    public void seek(long position) throws IOException {
      stream.seek(position);
    }

    @Override
    public int read() throws IOException {
      return stream.read();
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
      return stream.read(buffer, offset, length);
    }

    @Override
    public void close() throws IOException {
      stream.close();
    }

    @Override
    public void readFully(long position, byte[] buffer, int offset, int length) throws IOException {
      try (SeekableInputStream positioned = input.newStream()) {
        positioned.seek(position);
        new DataInputStream(positioned).readFully(buffer, offset, length);
      }
    }

    @Override
    public int readTail(byte[] buffer, int offset, int length) throws IOException {
      int available = (int) Math.min(input.getLength(), length);
      readFully(input.getLength() - available, buffer, offset, available);
      return available;
    }

    @Override
    public void readVectored(List<FileRange> ranges, IntFunction<ByteBuffer> allocate)
        throws IOException {
      String suffix = TRACKED_SUFFIX.get();
      if (suffix == null || input.location().endsWith(suffix)) {
        VECTORED_CALLS.incrementAndGet();
      }
      RangeReadable.super.readVectored(ranges, allocate);
    }
  }
}
