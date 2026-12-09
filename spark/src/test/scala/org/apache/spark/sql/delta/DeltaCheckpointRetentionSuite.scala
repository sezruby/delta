/*
 * Copyright (2021) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.delta

import java.io.File

import scala.collection.mutable

import org.apache.spark.sql.delta.DeltaHistoryManager.BufferingLogDeletionIterator
import org.apache.spark.sql.delta.coordinatedcommits.CatalogManagedMaintenanceIncompatible
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.{DeltaSQLCommandTest, DeltaSQLTestUtils}
import org.apache.spark.sql.delta.util.FileNames
import org.apache.hadoop.fs.{FileStatus, Path}

import org.apache.spark.sql.QueryTest
import org.apache.spark.util.ManualClock

/**
 * Tests for metadata cleanup deleting checkpoints older than
 * [[DeltaConfigs.CHECKPOINT_RETENTION_DURATION]].
 */
class DeltaCheckpointRetentionSuite extends QueryTest
  with DeltaRetentionSuiteBase
  with DeltaSQLTestUtils
  with DeltaSQLCommandTest {

  override protected def getLogFiles(dir: File): Seq[File] =
    getDeltaFiles(dir) ++ getCheckpointFiles(dir) ++ getCrcFiles(dir)

  private val checkpointConfigs: Seq[(String, Seq[(String, String)])] = Seq(
    "Classic" -> Seq(
      DeltaConfigs.CHECKPOINT_POLICY.defaultTablePropertyKey -> CheckpointPolicy.Classic.name),
    "Multipart" -> Seq(
      DeltaConfigs.CHECKPOINT_POLICY.defaultTablePropertyKey -> CheckpointPolicy.Classic.name,
      DeltaSQLConf.DELTA_CHECKPOINT_PART_SIZE.key -> "1")) ++
    V2Checkpoint.Format.ALL_AS_STRINGS.map { format =>
      s"V2 $format" -> Seq(
        DeltaConfigs.CHECKPOINT_POLICY.defaultTablePropertyKey -> CheckpointPolicy.V2.name,
        DeltaSQLConf.CHECKPOINT_V2_TOP_LEVEL_FILE_FORMAT.key -> format)
    }

  /**
   * A table whose commits and checkpoints are written on chosen days. Every commit inserts one
   * row, so version `v` has `v` rows.
   */
  private class TestTable(dir: File, tableProperties: Map[String, String] = Map.empty) {
    val startTime: Long = getStartTimeForRetentionTest
    val clock = new ManualClock(startTime)
    val log: DeltaLog = DeltaLog.forTable(spark, new Path(dir.getCanonicalPath), clock)
    val logDir = new File(log.logPath.toUri)
    private val path = dir.getCanonicalPath
    private val visitedFiles = mutable.Set.empty[String]

    private val properties = (Map(
      DeltaConfigs.CHECKPOINT_INTERVAL.key -> "100000",
      DeltaConfigs.ENABLE_EXPIRED_LOG_CLEANUP.key -> "false") ++ tableProperties)
      .map { case (k, v) => s"'$k' = '$v'" }.mkString(", ")
    sql(s"CREATE TABLE delta.`$path` (id INT) USING delta TBLPROPERTIES ($properties)")
    setModificationTimeOfNewFiles(log, clock, visitedFiles)

    /** Commits on `dayNum` one version per entry, writing a checkpoint for the marked ones. */
    def commit(dayNum: Int, versions: Seq[Long], checkpointAt: Set[Long]): Unit = {
      versions.zipWithIndex.foreach { case (version, i) =>
        val time = day(startTime, dayNum) + (i + 1) * minuteMillis
        assert(commitAt(time, Some(time).filter(_ => checkpointAt.contains(version))) == version)
      }
    }

    /**
     * Commits one version whose files are modified at `time`, then writes a checkpoint for it
     * modified at `checkpointTime` if one is given. Returns the version.
     */
    def commitAt(time: Long, checkpointTime: Option[Long] = None): Long = {
      clock.setTime(time)
      sql(s"INSERT INTO delta.`$path` VALUES (1)")
      setModificationTimeOfNewFiles(log, clock, visitedFiles)
      checkpointTime.foreach { checkpointTime =>
        clock.setTime(checkpointTime)
        log.checkpoint(log.update())
        setModificationTimeOfNewFiles(log, clock, visitedFiles)
      }
      log.update().version
    }

    def checkpointVersions: Set[Long] = getCheckpointVersions(logDir)
    def deltaVersions: Set[Long] = getDeltaVersions(logDir)

    def rowCountAt(version: Long): Long =
      spark.read.format("delta").option("versionAsOf", version).load(path).count()

    def cleanUp(): Unit = log.cleanUpExpiredLogs(log.update())
  }

  private val minuteMillis = 60 * 1000L
  private val hourMillis = 60 * minuteMillis
  private val allCheckpoints = Set[Long](2, 4, 6, 8, 10, 12, 14, 16)

  /** Day 0: checkpoints 2, 4, 6, 8. Day 1: checkpoints 10, 12, 14. Day 5: checkpoint 16. */
  private def writeThreeDays(table: TestTable): Unit = {
    table.commit(dayNum = 0, versions = 1L to 8L, checkpointAt = Set(2, 4, 6, 8))
    table.commit(dayNum = 1, versions = 9L to 14L, checkpointAt = Set(10, 12, 14))
    table.commit(dayNum = 5, versions = 15L to 16L, checkpointAt = Set(16))
  }

  private def withTimeTravelBeyondFileRetention(f: => Unit): Unit = {
    // The tests time travel further back than deletedFileRetentionDuration.
    withSQLConf(
      DeltaSQLConf.ENFORCE_TIME_TRAVEL_WITHIN_DELETED_FILE_RETENTION_DURATION.key -> "false") {
      f
    }
  }

  checkpointConfigs.foreach { case (configName, configs) =>
    test(s"delete checkpoints older than checkpointRetentionDuration [$configName]",
        CatalogManagedMaintenanceIncompatible) {
      withSQLConf(configs: _*) {
        withTimeTravelBeyondFileRetention {
          withTempDir { dir =>
            val table = new TestTable(dir)
            writeThreeDays(table)
            assert(table.checkpointVersions === allCheckpoints)

            table.cleanUp()

            // The default checkpointRetentionDuration is 2 days, so the cutoff is day 3. Days 0
            // and 1 keep their last checkpoint. No commit is older than the default
            // logRetentionDuration of 30 days.
            assert(table.checkpointVersions === Set(8, 14, 16))
            compareVersions(table.deltaVersions, "delta", 0 to 16)
            (0L to 16L).foreach { version =>
              assert(table.rowCountAt(version) === version, s"version $version")
            }
            // Versions after a deleted checkpoint replay from the previous kept checkpoint.
            def checkpointUsedFor(version: Long): Long =
              table.log.getSnapshotAt(version).logSegment.checkpointProvider.version
            assert(checkpointUsedFor(7) === -1)
            assert(checkpointUsedFor(13) === 8)
            assert(checkpointUsedFor(15) === 14)
          }
        }
      }
    }
  }

  test("checkpoints are kept until logRetentionDuration when the conf is off",
      CatalogManagedMaintenanceIncompatible) {
    withSQLConf(DeltaSQLConf.METADATA_CLEANUP_CHECKPOINT_RETENTION_ENABLED.key -> "false") {
      withTempDir { dir =>
        val table = new TestTable(dir)
        writeThreeDays(table)
        table.cleanUp()
        assert(table.checkpointVersions === allCheckpoints)
      }
    }
  }

  Seq(
    DeltaConfigs.CHECKPOINT_RETENTION_DURATION,
    DeltaConfigs.TABLE_FEATURE_DROP_TRUNCATE_HISTORY_LOG_RETENTION
  ).foreach { config =>
    test(s"${config.key} sets the cutoff", CatalogManagedMaintenanceIncompatible) {
      withTempDir { dir =>
        val table = new TestTable(dir, Map(config.key -> "interval 7 days"))
        writeThreeDays(table)

        // Day 5 minus 7 days is before day 0, so nothing is old enough.
        table.cleanUp()
        assert(table.checkpointVersions === allCheckpoints)

        // Day 9 minus 7 days is day 2, so days 0 and 1 keep only their last checkpoint.
        table.clock.setTime(day(table.startTime, 9))
        table.cleanUp()
        assert(table.checkpointVersions === Set(8, 14, 16))
      }
    }
  }

  test("the oldest checkpoint is kept when the commits before it are gone",
      CatalogManagedMaintenanceIncompatible) {
    withTimeTravelBeyondFileRetention {
      withTempDir { dir =>
        val table = new TestTable(dir)
        table.commit(dayNum = 0, versions = 1L to 6L, checkpointAt = Set(2, 4, 6))
        table.commit(dayNum = 1, versions = 7L to 8L, checkpointAt = Set(8))
        // An earlier cleanup deleted the commits before checkpoint 2.
        table.logDir.listFiles()
          .filter(f => FileNames.getFileVersionOpt(new Path(f.toURI)).exists(_ < 2))
          .foreach(f => assert(f.delete()))
        table.clock.setTime(day(table.startTime, 5))

        table.cleanUp()

        // Versions 2 to 5 can only be reconstructed from checkpoint 2.
        assert(table.checkpointVersions === Set(2, 6, 8))
        (2L to 8L).foreach { version =>
          assert(table.rowCountAt(version) === version, s"version $version")
        }
      }
    }
  }

  test("a checkpoint after a missing commit is kept", CatalogManagedMaintenanceIncompatible) {
    withTimeTravelBeyondFileRetention {
      withTempDir { dir =>
        val table = new TestTable(dir)
        writeThreeDays(table)
        table.logDir.listFiles()
          .filter(f => FileNames.getFileVersionOpt(new Path(f.toURI)).contains(5))
          .foreach(f => assert(f.delete()))

        table.cleanUp()

        // Versions 6 and 7 can only be reconstructed from checkpoint 6.
        assert(table.checkpointVersions === Set(6, 8, 14, 16))
        (6L to 16L).foreach { version =>
          assert(table.rowCountAt(version) === version, s"version $version")
        }
      }
    }
  }

  test("checkpoints before requireCheckpointProtectionBeforeVersion are kept",
      CatalogManagedMaintenanceIncompatible) {
    withTempDir { dir =>
      val table = new TestTable(dir, Map(
        s"delta.feature.${CheckpointProtectionTableFeature.name}" -> "supported",
        DeltaConfigs.REQUIRE_CHECKPOINT_PROTECTION_BEFORE_VERSION.key -> "5"))
      writeThreeDays(table)
      table.cleanUp()
      assert(table.checkpointVersions === Set(2, 4, 8, 14, 16))
    }
  }

  test("history truncation with an explicit retention does not delete newer checkpoints",
      CatalogManagedMaintenanceIncompatible) {
    withTempDir { dir =>
      val table = new TestTable(dir)
      writeThreeDays(table)
      table.log.cleanUpExpiredLogs(
        table.log.update(),
        deltaRetentionMillisOpt = Some(intervalStringToMillis("interval 30 days")))
      assert(table.checkpointVersions === allCheckpoints)
    }
  }

  /**
   * A layout for the concurrent cleanup test. Commits 8 and 9 have checkpoints and are written at
   * `commitTimes8And9` as (day, hour, minute), and the cleanup runs at `cleanupTime`. Each of
   * `otherCutoffs` is the cutoff of another cleanup, and the oldest version that it keeps.
   */
  private case class ConcurrentCleanupLayout(
      name: String,
      commitTimes8And9: Seq[(Int, Int, Int)],
      cleanupTime: (Int, Int, Int),
      expectedCheckpoints: Set[Long],
      otherCutoffs: Seq[((Int, Int, Int), Long)])

  private val concurrentCleanupLayouts = Seq(
    ConcurrentCleanupLayout(
      "commits every day",
      commitTimes8And9 = Seq((2, 1, 0), (2, 12, 0)),
      cleanupTime = (6, 1, 1),
      // Checkpoints up to version 10, the first commit two days after the log cutoff, are kept.
      // Days 3 and 4 keep only their last checkpoint.
      expectedCheckpoints = Set(4, 6, 7, 8, 9, 10, 11, 13, 15),
      otherCutoffs = Seq((1, 0, 0) -> 4L, (1, 12, 0) -> 7L, (2, 0, 0) -> 8L, (2, 1, 30) -> 9L)),
    ConcurrentCleanupLayout(
      "no commits on day 2",
      commitTimes8And9 = Seq((3, 0, 30), (3, 0, 40)),
      cleanupTime = (6, 23, 59),
      // A cleanup with a cutoff on day 2 keeps checkpoint 8 from day 3. Checkpoints up to version
      // 8, the first commit two days after the log cutoff, are kept.
      expectedCheckpoints = Set(4, 6, 7, 8, 11, 13, 15),
      otherCutoffs = Seq((2, 0, 0) -> 8L, (2, 23, 0) -> 8L)))

  for {
    layout <- concurrentCleanupLayouts
    ((cutoffDay, cutoffHour, cutoffMinute), expectedOldestVersion) <- layout.otherCutoffs
  } test(s"a concurrent cleanup keeps the checkpoint it needs [${layout.name}, other cutoff " +
      f"day $cutoffDay $cutoffHour%02d:$cutoffMinute%02d]", CatalogManagedMaintenanceIncompatible) {
    withTimeTravelBeyondFileRetention {
      withTempDir { dir =>
        val table = new TestTable(dir, Map(
          DeltaConfigs.LOG_RETENTION.key -> "interval 5 days",
          DeltaConfigs.TOMBSTONE_RETENTION.key -> "interval 1 days",
          DeltaConfigs.CHECKPOINT_RETENTION_DURATION.key -> "interval 1 days"))
        // The test starts at 01:00 UTC.
        def at(dayNum: Int, hour: Int, minute: Int): Long =
          day(table.startTime, dayNum) + (hour - 1) * hourMillis + minute * minuteMillis
        def commit(time: Long, checkpointTime: Option[Long] = None): Unit =
          table.commitAt(time, checkpointTime)
        commit(at(0, 1, 1), checkpointTime = Some(at(0, 1, 1)))
        // Checkpoint 2 finishes after midnight, after commit 4 and its checkpoint.
        commit(at(0, 23, 50), checkpointTime = Some(at(1, 0, 20)))
        commit(at(0, 23, 58))
        commit(at(1, 0, 2), checkpointTime = Some(at(1, 0, 3)))
        commit(at(1, 6, 0))
        commit(at(1, 12, 0), checkpointTime = Some(at(1, 12, 0)))
        commit(at(1, 18, 0), checkpointTime = Some(at(1, 18, 0)))
        layout.commitTimes8And9.foreach { case (d, h, m) =>
          commit(at(d, h, m), checkpointTime = Some(at(d, h, m)))
        }
        Seq(3, 4).foreach { dayNum =>
          commit(at(dayNum, 1, 0), checkpointTime = Some(at(dayNum, 1, 0)))
          commit(at(dayNum, 1, 1), checkpointTime = Some(at(dayNum, 1, 1)))
        }
        commit(at(6, 1, 0))
        commit(at(6, 1, 1), checkpointTime = Some(at(6, 1, 1)))
        assert(table.checkpointVersions === Set(1, 2, 4, 6, 7, 8, 9, 10, 11, 12, 13, 15))

        // The other cleanup lists the log before this one deletes anything, and deletes its
        // expired files after this one.
        val log = table.log
        val listing = log.store
          .listFrom(FileNames.listingPrefix(log.logPath, 0), log.newDeltaHadoopConf())
          .filter(f => FileNames.isCheckpointFile(f) || FileNames.isDeltaFile(f) ||
            FileNames.isChecksumFile(f))
          .toArray
        val latestCheckpointVersion = log.readLastCheckpointFile().get.version

        val (d, h, m) = layout.cleanupTime
        table.clock.setTime(at(d, h, m))
        table.cleanUp()

        // The log cutoff is day 1, so versions 0 to 3 expire and checkpoint 4 is the oldest.
        // The checkpoint cutoff is day 5.
        assert(table.checkpointVersions === layout.expectedCheckpoints)
        compareVersions(table.deltaVersions, "delta", 4 to 15)

        val fs = log.logPath.getFileSystem(log.newDeltaHadoopConf())
        new BufferingLogDeletionIterator(
            listing.iterator,
            at(cutoffDay, cutoffHour, cutoffMinute),
            latestCheckpointVersion - 1,
            log.getDeltaFileChecksumOrCheckpointVersion)
          .foreach(f => fs.delete(f.getPath, false))
        assert(table.deltaVersions.min === expectedOldestVersion)
        (expectedOldestVersion to 15L).foreach { version =>
          assert(table.rowCountAt(version) === version, s"version $version")
        }
      }
    }
  }

  test("checkpointFilesToThin") {
    withTempDir { dir =>
      val log = DeltaLog.forTable(spark, new Path(dir.getCanonicalPath))
      val dayMillis = intervalStringToMillis("interval 1 day")
      def at(dayNum: Int, hour: Int, minute: Int = 0): Long =
        dayNum * dayMillis + hour * hourMillis + minute * minuteMillis
      def status(path: Path, time: Long, length: Long = 1L): FileStatus =
        new FileStatus(length, false, 1, 1L, time, path)
      def classic(version: Long, time: Long, length: Long = 1L): Seq[FileStatus] =
        Seq(status(FileNames.checkpointFileSingular(log.logPath, version), time, length))
      def multiPart(version: Long, time: Long, numParts: Int, present: Int): Seq[FileStatus] =
        FileNames.checkpointFileWithParts(log.logPath, version, numParts)
          .take(present).map(status(_, time))
      def thin(
          files: Seq[FileStatus],
          missingCommits: Seq[(Long, Long)] = Nil,
          maxDeletableTime: Long = at(10, 0),
          minDeletableVersion: Long = 0,
          maxDeletableVersionExclusive: Long = Long.MaxValue): Set[Long] =
        log.checkpointFilesToThin(files, missingCommits, maxDeletableTime, minDeletableVersion,
          maxDeletableVersionExclusive).map(f => FileNames.getFileVersion(f.getPath)).toSet

      val day0 = classic(10, at(0, 1)) ++ classic(20, at(0, 9)) ++ classic(30, at(0, 23))
      val day1 = classic(40, at(1, 1)) ++ classic(50, at(1, 12)) ++ classic(60, at(1, 18))
      // Keep the last checkpoint of each UTC day.
      assert(thin(day0 ++ day1) === Set(10, 20, 40, 50))
      assert(thin(classic(10, at(0, 1)) ++ classic(40, at(1, 1))) === Set.empty)
      // Keep the last checkpoint of each range of 1000 versions.
      assert(thin(classic(990, at(0, 1)) ++ classic(1010, at(0, 2)) ++ classic(1020, at(0, 3))) ===
        Set(1010))
      // Keep a checkpoint if a commit since the previous kept checkpoint is missing.
      assert(thin(day0 ++ day1, missingCommits = Seq((0L, 5L))) === Set(20, 40, 50))
      assert(thin(day0 ++ day1, missingCommits = Seq((15L, 15L))) === Set(10, 40, 50))
      assert(thin(day0 ++ day1, missingCommits = Seq((35L, 38L))) === Set(10, 20, 50))
      assert(thin(day0 ++ day1, missingCommits = Seq((61L, 70L))) === Set(10, 20, 40, 50))
      // Only checkpoints modified before maxDeletableTime are deleted.
      assert(thin(day0 ++ day1, maxDeletableTime = at(1, 12) + 1) === Set(10, 20, 40, 50))
      assert(thin(day0 ++ day1, maxDeletableTime = at(1, 12)) === Set(10, 20, 40))
      // Only versions in [minDeletableVersion, maxDeletableVersionExclusive) are deleted.
      assert(thin(day0 ++ day1, minDeletableVersion = 20) === Set(20, 40, 50))
      assert(thin(day0 ++ day1, maxDeletableVersionExclusive = 50) === Set(10, 20, 40))
      // Versions with no complete checkpoint are deleted when deletable, and are never the last
      // checkpoint of a day.
      val incomplete = multiPart(35, at(0, 23, 30), numParts = 3, present = 2)
      assert(thin(day0 ++ incomplete) === Set(10, 20, 35))
      assert(thin(day0 ++ incomplete, maxDeletableTime = at(0, 23, 30)) === Set(10, 20))
      assert(thin(day0 ++ incomplete, maxDeletableVersionExclusive = 35) === Set(10, 20))
      assert(thin(day0 ++ classic(35, at(0, 23, 30), length = 0)) === Set(10, 20, 35))
      // All the files of a deleted version are deleted, including an incomplete checkpoint
      // next to a complete one.
      val mixed = classic(20, at(0, 9)) ++ multiPart(20, at(0, 9), numParts = 3, present = 2)
      val deleted = log.checkpointFilesToThin(
        mixed ++ classic(30, at(0, 23)), Nil, at(10, 0), 0, Long.MaxValue)
      assert(deleted.map(_.getPath).toSet === mixed.map(_.getPath).toSet)
      assert(thin(Seq.empty) === Set.empty)
    }
  }
}
