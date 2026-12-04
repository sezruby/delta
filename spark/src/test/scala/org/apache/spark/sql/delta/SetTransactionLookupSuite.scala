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
import java.util.UUID
import java.util.concurrent.TimeUnit

// scalastyle:off import.ordering.noEmptyLine
import org.apache.spark.sql.delta.DeltaTestUtils.{countSparkJobs, createTestAddFile}
import org.apache.spark.sql.delta.actions.SetTransaction
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.test.DeltaTestImplicits._
import org.apache.hadoop.fs.Path

import org.apache.spark.sql.{QueryTest, SaveMode}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.util.{Clock, ManualClock, SystemClock}

/**
 * Tests that [[OptimisticTransaction.txnVersion]] answers from the `txn` actions alone when the
 * checksum cannot serve the SetTransactions, without reconstructing the snapshot state.
 */
class SetTransactionLookupSuite
  extends QueryTest
  with SharedSparkSession
  with DeltaSQLCommandTest {

  // The tables below have more SetTransactions than this, so the checksum cannot carry them.
  private val maxSetTransactionsInCrc = 2

  protected override def sparkConf = super.sparkConf
    .set(DeltaSQLConf.DELTA_MAX_SET_TRANSACTIONS_IN_CRC.key, maxSetTransactionsInCrc.toString)
    // Tests otherwise validate the checksum when a transaction starts, which reconstructs the
    // state. Disable it to simulate prod behaviour.
    .set(DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED.key, "true")
    .set(DeltaSQLConf.INCREMENTAL_COMMIT_FORCE_VERIFY_IN_TESTS.key, "false")

  private val checkpointConfigs: Seq[(String, Seq[(String, String)])] = Seq(
    "Classic" -> Seq(
      DeltaConfigs.CHECKPOINT_POLICY.defaultTablePropertyKey -> CheckpointPolicy.Classic.name),
    "Multipart" -> Seq(
      DeltaConfigs.CHECKPOINT_POLICY.defaultTablePropertyKey -> CheckpointPolicy.Classic.name,
      DeltaSQLConf.DELTA_CHECKPOINT_PART_SIZE.key -> "1")) ++
    V2Checkpoint.Format.ALL_AS_STRINGS.toSeq.sorted.map { format =>
      s"V2 $format" -> Seq(
        DeltaConfigs.CHECKPOINT_POLICY.defaultTablePropertyKey -> CheckpointPolicy.V2.name,
        DeltaSQLConf.CHECKPOINT_V2_TOP_LEVEL_FILE_FORMAT.key -> format)
    }

  private def commitTxns(log: DeltaLog, txns: SetTransaction*): Unit = {
    log.startTransaction().commit(
      txns :+ createTestAddFile(encodedPath = s"file-${UUID.randomUUID()}"),
      DeltaOperations.Write(SaveMode.Append))
  }

  /** Loads the latest snapshot from storage, so its state has not been reconstructed. */
  private def freshSnapshot(path: Path, clock: Clock = new SystemClock()): Snapshot = {
    DeltaLog.clearCache()
    val snapshot = DeltaLog.forTable(spark, path, clock).update()
    assert(!snapshot.stateReconstructionTriggered)
    assert(snapshot.checksumOpt.flatMap(_.setTransactions).isEmpty)
    snapshot
  }

  /** The SetTransactions of the latest snapshot, from a state reconstruction. */
  private def reconstructedSetTransactions(path: Path): Set[SetTransaction] = {
    withSQLConf(DeltaSQLConf.DELTA_READ_SET_TRANSACTIONS_FROM_CRC.key -> "false") {
      DeltaLog.clearCache()
      val snapshot = DeltaLog.forTable(spark, path).update()
      val txns = snapshot.setTransactions.toSet
      assert(snapshot.stateReconstructionTriggered)
      txns
    }
  }

  private def txnVersion(snapshot: Snapshot, appId: String): Long =
    snapshot.deltaLog.startTransaction(None, Some(snapshot)).txnVersion(appId)

  /**
   * Creates a table whose SetTransactions are spread over the checkpoint (if any) and the deltas
   * after it, and returns the expected version per app id.
   */
  private def createTable(path: Path, checkpoint: Option[Boolean]): Map[String, Long] = {
    spark.range(1).write.format("delta").save(path.toString)
    val log = DeltaLog.forTable(spark, path)
    commitTxns(log, SetTransaction("app-a", 1, Some(1)), SetTransaction("app-b", 5, Some(1)))
    commitTxns(log, SetTransaction("app-a", 2, Some(2)), SetTransaction("app-e", 9, Some(2)))
    // checkpoint = Some(true): a checkpoint here, with deltas after it.
    if (checkpoint.contains(true)) log.checkpoint()
    commitTxns(log, SetTransaction("app-a", 7, Some(3)), SetTransaction("app-c", 3, Some(3)))
    // The version of an app id may go down; the latest commit wins.
    commitTxns(log, SetTransaction("app-d", 0, Some(4)), SetTransaction("app-e", 4, Some(4)))
    // checkpoint = Some(false): a checkpoint at the latest version, without deltas after it.
    if (checkpoint.contains(false)) log.checkpoint()
    Map("app-a" -> 7L, "app-b" -> 5L, "app-c" -> 3L, "app-d" -> 0L, "app-e" -> 4L)
  }

  private val layouts: Seq[(String, Option[Boolean], Seq[(String, String)])] =
    ("No checkpoint", None, Seq.empty[(String, String)]) +:
      checkpointConfigs.map { case (name, confs) => (name, Some(true), confs) } :+
      (("Classic, at the latest version", Some(false), checkpointConfigs.head._2))

  layouts.foreach { case (name, checkpoint, confs) =>
    test(s"txnVersion matches the state without reconstructing it - $name") {
      withSQLConf(confs: _*) {
        withTempDir { dir =>
          val path = new Path(dir.getCanonicalPath)
          val expected = createTable(path, checkpoint)
          val snapshot = freshSnapshot(path)
          assert(snapshot.checkpointProvider.isEmpty === checkpoint.isEmpty)
          if (name == "Multipart") assert(snapshot.checkpointProvider.topLevelFiles.size > 1)
          if (name.startsWith("V2")) {
            // The file actions live in sidecars; the txn actions in the top-level file.
            val sidecars = new File(dir, "_delta_log/_sidecars").listFiles()
            assert(sidecars != null && sidecars.nonEmpty)
          }

          val lookups = expected + ("missing" -> -1L)
          // One job reads the txn actions; later lookups on the same snapshot need none.
          assert(countSparkJobs(spark.sparkContext,
            assert(txnVersion(snapshot, "app-a") === 7L)) === 1)
          assert(countSparkJobs(spark.sparkContext, lookups.foreach { case (appId, version) =>
            assert(txnVersion(snapshot, appId) === version, s"appId $appId")
          }) === 0)
          assert(!snapshot.stateReconstructionTriggered)

          // The reconstructed state agrees.
          assert(snapshot.transactions === expected)
          assert(snapshot.stateReconstructionTriggered)
        }
      }
    }
  }

  test("txnVersion drops expired SetTransactions like the state reconstruction") {
    withTempDir { dir =>
      val path = new Path(dir.getCanonicalPath)
      val clock = new ManualClock(System.currentTimeMillis())
      sql(s"CREATE TABLE delta.`$path` (id INT) USING delta " +
        "TBLPROPERTIES ('delta.setTransactionRetentionDuration' = 'interval 1 days')")
      val now = clock.getTimeMillis()
      val hours = TimeUnit.HOURS.toMillis(1)
      DeltaLog.clearCache()
      val log = DeltaLog.forTable(spark, path, clock)
      commitTxns(log,
        SetTransaction("expired", 1, Some(now - 48 * hours)),
        SetTransaction("live", 2, Some(now)),
        SetTransaction("expiresAfterCheckpoint", 3, Some(now - 23 * hours)),
        SetTransaction("noTimestamp", 4, None))
      log.checkpoint()
      // After the clock advances by 2 hours below, the retention boundary is `now - 22 hours`.
      commitTxns(log,
        SetTransaction("expiredInDelta", 5, Some(now - 48 * hours)),
        SetTransaction("noTimestampInDelta", 6, None),
        SetTransaction("atBoundary", 7, Some(now - 22 * hours)),
        SetTransaction("pastBoundary", 8, Some(now - 22 * hours + 1)))
      // Still live when the checkpoint was written, expired by the time of the lookup.
      clock.advance(2 * hours)

      val snapshot = freshSnapshot(path, clock)
      assert(!snapshot.checkpointProvider.isEmpty)
      val expected = Map("live" -> 2L, "pastBoundary" -> 8L)
      Seq("expired", "expiresAfterCheckpoint", "noTimestamp", "expiredInDelta",
          "noTimestampInDelta", "atBoundary", "pastBoundary", "live").foreach { appId =>
        assert(txnVersion(snapshot, appId) === expected.getOrElse(appId, -1L), s"appId $appId")
      }
      assert(!snapshot.stateReconstructionTriggered)
      assert(snapshot.transactions === expected)
    }
  }

  test("txnVersion reconstructs the state when the lookup is disabled") {
    withSQLConf(
        DeltaSQLConf.DELTA_SET_TRANSACTIONS_LOOKUP_WITHOUT_STATE_RECONSTRUCTION.key -> "false") {
      withTempDir { dir =>
        val path = new Path(dir.getCanonicalPath)
        createTable(path, checkpoint = Some(true))
        val snapshot = freshSnapshot(path)
        assert(txnVersion(snapshot, "app-a") === 7L)
        assert(snapshot.stateReconstructionTriggered)
      }
    }
  }

  test("the next checksum carries the SetTransactions read for txnVersion") {
    withTempDir { dir =>
      val path = new Path(dir.getCanonicalPath)
      // Few enough SetTransactions for the checksum, but written without them.
      withSQLConf(DeltaSQLConf.DELTA_WRITE_SET_TRANSACTIONS_IN_CRC.key -> "false") {
        spark.range(1).write.format("delta").save(path.toString)
        commitTxns(DeltaLog.forTable(spark, path), SetTransaction("app-a", 1, Some(1)))
      }
      val snapshot = freshSnapshot(path)
      val txn = snapshot.deltaLog.startTransaction(None, Some(snapshot))
      assert(txn.txnVersion("app-a") === 1L)
      txn.commit(Seq(SetTransaction("app-b", 3, Some(2))), DeltaOperations.Write(SaveMode.Append))
      assert(!snapshot.stateReconstructionTriggered)

      // As after a state reconstruction, the new checksum carries them, so lookups on the new
      // snapshot need no job.
      val newSnapshot = DeltaLog.forTable(spark, path).update()
      assert(newSnapshot.checksumOpt.flatMap(_.setTransactions).map(_.toSet) ===
        Some(reconstructedSetTransactions(path)))
      assert(countSparkJobs(spark.sparkContext,
        assert(txnVersion(newSnapshot, "app-b") === 3L)) === 0)
    }
  }

  test("a repeated idempotent write is skipped without reconstructing the state") {
    withTempDir { dir =>
      val path = new Path(dir.getCanonicalPath)
      def write(appId: String, txnVersion: Long): Unit =
        spark.range(10).write.format("delta").mode("append")
          .option("txnAppId", appId).option("txnVersion", txnVersion).save(path.toString)

      (0 to maxSetTransactionsInCrc).foreach(i => write(s"other-$i", txnVersion = 0))
      write("app", txnVersion = 1)
      val snapshot = freshSnapshot(path)
      write("app", txnVersion = 1)
      assert(DeltaLog.forTable(spark, path).update() eq snapshot)
      assert(!snapshot.stateReconstructionTriggered)
      assert(spark.read.format("delta").load(path.toString).count() ===
        10 * (maxSetTransactionsInCrc + 2))
    }
  }
}
