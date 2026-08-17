package lab;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.maintenance.api.DeleteOrphanFiles;
import org.apache.iceberg.flink.maintenance.api.ExpireSnapshots;
import org.apache.iceberg.flink.maintenance.api.JdbcLockFactory;
import org.apache.iceberg.flink.maintenance.api.MaintenanceTaskBuilder;
import org.apache.iceberg.flink.maintenance.api.RewriteDataFiles;
import org.apache.iceberg.flink.maintenance.api.TableMaintenance;
import org.apache.iceberg.flink.maintenance.api.TriggerLockFactory;

/**
 * Iceberg's own TableMaintenance, run against the tables the other tools in this
 * series wrote.
 *
 * <p>Every knob is an environment variable so a run is reproducible from the
 * note without editing Java. Nothing here is clever; the point of the branch is
 * what Iceberg does under concurrent commits, not what this file does.
 *
 * <p>The task set is deliberately partial. ConvertEqualityDeletes appears in the
 * nightly documentation and in no released version — checked against the 1.10.2
 * and 1.11.0 iceberg-flink-runtime-1.20 jars, where the only match is
 * org.apache.iceberg.actions.ConvertEqualityDeleteStrategy, which is not a
 * maintenance task and is absent from the maintenance/api package. So the
 * treatment for accumulated equality deletes here is RewriteDataFiles, which
 * resolves them by rewriting the data files they apply to.
 */
public final class MaintenanceJob {

  private MaintenanceJob() {}

  public static void main(String[] args) throws Exception {
    final String namespace = required("MAINT_NAMESPACE");
    final String tableName = required("MAINT_TABLE");

    final Map<String, String> catalogProps = new HashMap<>();
    catalogProps.put("type", "rest");
    catalogProps.put("uri", env("ICEBERG_URI", "http://lakekeeper:8181/catalog"));
    catalogProps.put("warehouse", env("ICEBERG_WAREHOUSE", "lakehouse"));
    catalogProps.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
    catalogProps.put("s3.endpoint", env("S3_ENDPOINT", "http://minio:9000"));
    catalogProps.put("s3.path-style-access", "true");
    catalogProps.put("s3.access-key-id", env("S3_KEY", "minio"));
    catalogProps.put("s3.secret-access-key", env("S3_SECRET", "minio12345"));
    catalogProps.put("client.region", env("S3_REGION", "local-01"));

    // A REST catalog never reads a Hadoop config file; the empty Configuration
    // exists only because CatalogLoader.rest demands the type.
    final CatalogLoader catalogLoader =
        CatalogLoader.rest("lakekeeper", new Configuration(), catalogProps);
    final TableLoader tableLoader =
        TableLoader.fromCatalog(
            catalogLoader, TableIdentifier.of(Namespace.of(namespace), tableName));

    final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    // The maintenance graph keeps state in the trigger manager and the lock
    // remover; without checkpointing a task failure loses the lock and the next
    // run blocks on a lock nobody holds.
    env.enableCheckpointing(intEnv("MAINT_CHECKPOINT_MS", 60_000));

    // JDBC over ZooKeeper: postgres-meta is already in this stand, and this
    // branch drops every service the Fluss chain needed. Running ZooKeeper only
    // to hold a lock would add a container to a measurement about container count.
    final Map<String, String> lockProps = new HashMap<>();
    lockProps.put(JdbcLockFactory.INIT_LOCK_TABLES_PROPERTY, "true");
    lockProps.put("jdbc.user", env("LOCK_JDBC_USER", "lakekeeper"));
    lockProps.put("jdbc.password", env("LOCK_JDBC_PASSWORD", "lakekeeper"));
    final TriggerLockFactory lockFactory =
        new JdbcLockFactory(
            env("LOCK_JDBC_URI", "jdbc:postgresql://postgres-meta:5432/flink_maintenance"),
            // one lock id per table: two tables under maintenance at once must
            // not serialise on each other, or measurement 1's abort counts
            // would be measuring this file instead of Iceberg
            env("LOCK_ID", namespace + "." + tableName),
            lockProps);

    final TableMaintenance.Builder builder =
        TableMaintenance.forTable(env, tableLoader, lockFactory)
            .rateLimit(Duration.ofSeconds(longEnv("MAINT_RATE_LIMIT_SECONDS", 60)))
            .lockCheckDelay(Duration.ofSeconds(longEnv("MAINT_LOCK_CHECK_DELAY_SECONDS", 10)))
            .parallelism(intEnv("MAINT_PARALLELISM", 1));

    if (boolEnv("MAINT_REWRITE_ENABLED", true)) {
      builder.add(rewrite());
    }
    if (boolEnv("MAINT_EXPIRE_ENABLED", false)) {
      builder.add(expire());
    }
    if (boolEnv("MAINT_ORPHANS_ENABLED", false)) {
      builder.add(orphans());
    }

    builder.append();
    env.execute(env("MAINT_JOB_NAME", "maintenance-" + namespace + "." + tableName));
  }

  /**
   * RewriteDataFiles.
   *
   * <p>Note for the note: the brief asked for {@code max-concurrent-file-group-rewrites}
   * to be quoted if it made the difference. That option does not exist on the
   * Flink builder — it belongs to the Spark action. The Flink surface offers
   * parallelism() plus the file-group size bounds below, and this is what the
   * run can actually turn.
   */
  private static RewriteDataFiles.Builder rewrite() {
    RewriteDataFiles.Builder b =
        RewriteDataFiles.builder()
            // partial progress is the difference between "one abort loses the
            // whole rewrite" and "one abort loses one file group". Fluss's
            // compactor had no equivalent, which is a candidate explanation for
            // 6 of 45 and is why this defaults on.
            .partialProgressEnabled(boolEnv("MAINT_PARTIAL_PROGRESS", true))
            .partialProgressMaxCommits(intEnv("MAINT_PARTIAL_PROGRESS_MAX_COMMITS", 10))
            .deleteFileThreshold(intEnv("MAINT_DELETE_FILE_THRESHOLD", 1))
            .minInputFiles(intEnv("MAINT_MIN_INPUT_FILES", 2))
            .targetFileSizeBytes(longEnv("MAINT_TARGET_FILE_SIZE_BYTES", 128L * 1024 * 1024))
            .maxFileGroupSizeBytes(longEnv("MAINT_MAX_FILE_GROUP_BYTES", 512L * 1024 * 1024))
            .rewriteAll(boolEnv("MAINT_REWRITE_ALL", false));

    // 0 means "no cap"; the builder rejects a non-positive value, so the knob is
    // only applied when it was actually set. The cap exists for the ingestr
    // table, where an uncapped rewrite is a 1.6M-record job on a 2G TaskManager.
    int maxFiles = intEnv("MAINT_MAX_FILES_TO_REWRITE", 0);
    if (maxFiles > 0) {
      b = b.maxFilesToRewrite(maxFiles);
    }
    long maxBytes = longEnv("MAINT_MAX_REWRITE_BYTES", 0);
    if (maxBytes > 0) {
      b = b.maxRewriteBytes(maxBytes);
    }

    return schedule(b);
  }

  private static ExpireSnapshots.Builder expire() {
    return schedule(
        ExpireSnapshots.builder()
            .maxSnapshotAge(Duration.ofHours(longEnv("MAINT_EXPIRE_MAX_AGE_HOURS", 2)))
            .retainLast(intEnv("MAINT_EXPIRE_RETAIN_LAST", 20))
            .cleanExpiredMetadata(boolEnv("MAINT_EXPIRE_CLEAN_METADATA", true))
            .deleteBatchSize(intEnv("MAINT_DELETE_BATCH_SIZE", 100)));
  }

  /**
   * DeleteOrphanFiles, scoped to one table's own location.
   *
   * <p>The warehouse holds seven other labs' tables. A warehouse-wide orphan
   * sweep would be free to delete files belonging to tables this branch is not
   * measuring, and "the maintenance run ate lab 3" is not a finding anyone
   * needs. minAge is deliberately conservative for the same reason: a file
   * younger than the window may belong to a commit in flight.
   */
  private static DeleteOrphanFiles.Builder orphans() {
    DeleteOrphanFiles.Builder b =
        DeleteOrphanFiles.builder()
            .minAge(Duration.ofHours(longEnv("MAINT_ORPHAN_MIN_AGE_HOURS", 24)))
            .deleteBatchSize(intEnv("MAINT_DELETE_BATCH_SIZE", 100));
    String location = env("MAINT_ORPHAN_LOCATION", "");
    if (!location.isEmpty()) {
      b = b.location(location);
    }
    return schedule(b);
  }

  /**
   * One schedule for every task.
   *
   * <p>An interval alone would make the run a clock test. The equality-delete
   * triggers are the ones that matter here: RisingWave produces roughly twelve
   * delete files a minute, so "fire when N equality-delete files have appeared"
   * is the predicate that decides whether maintenance can keep up with a writer
   * that never stops.
   */
  private static <B extends MaintenanceTaskBuilder<B>> B schedule(B b) {
    b.scheduleOnInterval(Duration.ofSeconds(longEnv("MAINT_SCHEDULE_INTERVAL_SECONDS", 120)));
    int eqFiles = intEnv("MAINT_SCHEDULE_EQ_DELETE_FILES", 0);
    if (eqFiles > 0) {
      b.scheduleOnEqDeleteFileCount(eqFiles);
    }
    int commits = intEnv("MAINT_SCHEDULE_COMMIT_COUNT", 0);
    if (commits > 0) {
      b.scheduleOnCommitCount(commits);
    }
    int dataFiles = intEnv("MAINT_SCHEDULE_DATA_FILE_COUNT", 0);
    if (dataFiles > 0) {
      b.scheduleOnDataFileCount(dataFiles);
    }
    return b;
  }

  private static String env(String key, String fallback) {
    String v = System.getenv(key);
    return v == null || v.isEmpty() ? fallback : v;
  }

  private static String required(String key) {
    String v = System.getenv(key);
    if (v == null || v.isEmpty()) {
      throw new IllegalArgumentException("missing required environment variable " + key);
    }
    return v;
  }

  private static int intEnv(String key, int fallback) {
    return Integer.parseInt(env(key, Integer.toString(fallback)));
  }

  private static long longEnv(String key, long fallback) {
    return Long.parseLong(env(key, Long.toString(fallback)));
  }

  private static boolean boolEnv(String key, boolean fallback) {
    return Boolean.parseBoolean(env(key, Boolean.toString(fallback)));
  }
}
