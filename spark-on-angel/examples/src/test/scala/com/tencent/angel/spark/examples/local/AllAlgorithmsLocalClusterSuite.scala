/*
 * Tencent is pleased to support the open source community by making Angel available.
 *
 * Copyright (C) 2017-2018 THL A29 Limited, a Tencent company. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in
 * compliance with the License. You may obtain a copy of the License at
 *
 * https://opensource.org/licenses/Apache-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 *
 */
package com.tencent.angel.spark.examples.local

import java.io.{File, PrintWriter}

import com.tencent.angel.conf.AngelConf
import com.tencent.angel.ml.math2.VFactory
import com.tencent.angel.spark.context.PSContext
import com.tencent.angel.spark.ml.ann.algo.Hnsw
import com.tencent.angel.spark.ml.ann.utils.DataUtils
import com.tencent.angel.spark.ml.graph.algo.cliques.kclique.KClique
import com.tencent.angel.spark.ml.graph.algo.communitydetection.louvain.Louvain
import com.tencent.angel.spark.ml.graph.algo.communitydetection.lpa.LPA
import com.tencent.angel.spark.ml.graph.algo.connectedcomponent.scc.SCC
import com.tencent.angel.spark.ml.graph.algo.connectedcomponent.wcc.WCC
import com.tencent.angel.spark.ml.graph.algo.embedding.deepwalkNoWeight.DeepWalkNoWeight
import com.tencent.angel.spark.ml.graph.algo.embedding.node2vec.Node2Vec
import com.tencent.angel.spark.ml.graph.algo.rank.hindex.HIndex
import com.tencent.angel.spark.ml.graph.algo.rank.kcore.KCore
import com.tencent.angel.spark.ml.graph.algo.rank.pagerank.vertexcut.PageRank
import com.tencent.angel.spark.ml.graph.algo.statistics.lccUndirected.LccUndirected
import com.tencent.angel.spark.ml.graph.algo.statistics.sssp.SSSP
import com.tencent.angel.spark.ml.graph.algo.statistics.triangle.TriangleCountingUndirected
import com.tencent.angel.spark.ml.graph.utils.GraphIO
import com.tencent.angel.spark.ml.time_series.feature.TimeSeriesFeatures
import com.tencent.angel.spark.models.PSVector
import com.tencent.angel.spark.util.VectorUtils
import org.apache.spark.ml.linalg.Vectors
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.storage.StorageLevel
import org.apache.spark.{SparkConf, SparkContext}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

/**
  * One local-cluster case that drives every algorithm family shipped in this repository.
  *
  * <p>A single embedded cluster (Spark local + Angel PS in `LOCAL` mode) is started once and all
  * algorithms run against it in turn, on the small data sets that ship with the repository. Each
  * algorithm is registered as a named case; every case is executed, its failure never aborts the
  * remaining ones, and a summary table is printed (and written to
  * `target/local-cluster-report.txt`) before the suite decides pass/fail.</p>
  *
  * <p>The algorithms are invoked through the same builder API that the corresponding classes in
  * `com.tencent.angel.spark.examples.local` use, so this case doubles as the smoke test for those
  * examples without paying the cost of a JVM and a cluster per example.</p>
  */
class AllAlgorithmsLocalClusterSuite extends AnyFunSuite with BeforeAndAfterAll {

  private case class Case(name: String, family: String, body: () => String)

  private case class Result(name: String, family: String, status: String, detail: String,
      millis: Long)

  private val results = scala.collection.mutable.ArrayBuffer[Result]()

  private var ss: SparkSession = _
  private var sc: SparkContext = _

  /** `data/` lives at the repository root while the tests run inside the module directory. */
  private val repoRoot: File = {
    val cwd = new File(System.getProperty("user.dir")).getAbsoluteFile
    val candidates = Seq(cwd, cwd.getParentFile, cwd.getParentFile.getParentFile,
      cwd.getParentFile.getParentFile.getParentFile).filter(_ != null)
    candidates.find(dir => new File(dir, "data/bc/karate_club_network.txt").isFile)
      .getOrElse(sys.error(s"cannot locate the repository data directory from $cwd"))
  }

  private val outRoot: File = new File(repoRoot, "target/local-cluster-cases")

  private def data(relative: String): String = new File(repoRoot, relative).getPath

  private def out(name: String): String = new File(outRoot, name).getPath

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    val conf = new SparkConf()
      .setMaster("local[2]")
      .setAppName("all-algorithms-local-cluster")
      .set("spark.ps.model", "LOCAL")
      .set("spark.ps.instances", "1")
      .set("spark.ps.cores", "1")
      .set("spark.ui.enabled", "false")
      .set(AngelConf.ANGEL_PSAGENT_UPDATE_SPLIT_ADAPTION_ENABLE, "false")
    ss = SparkSession.builder().config(conf).getOrCreate()
    sc = ss.sparkContext
    sc.setLogLevel("WARN")
    sc.setCheckpointDir(out("cp"))
    PSContext.getOrCreate(sc)
  }

  override protected def afterAll(): Unit = {
    try {
      PSContext.stop()
    } finally {
      if (sc != null) sc.stop()
      super.afterAll()
    }
  }

  private def runCase(c: Case): Unit = {
    val start = System.currentTimeMillis()
    val result =
      try {
        Result(c.name, c.family, "PASS", c.body(), System.currentTimeMillis() - start)
      } catch {
        case t: Throwable =>
          val detail = s"${t.getClass.getSimpleName}: ${Option(t.getMessage).getOrElse("")}"
            .replace('\n', ' ').take(300)
          Result(c.name, c.family, "FAIL", detail, System.currentTimeMillis() - start)
      }
    results.synchronized(results += result)
    println("%-7s %-22s %6d ms  %s".format(
      s"[${result.status}]", result.name, result.millis, result.detail))
  }

  private def graph(input: String, sep: String = " "): DataFrame =
    GraphIO.load(input, isWeighted = false, sep = sep)

  /** Loads the graph, runs the algorithm, materialises the result and reports its size. */
  private def check(name: String, df: DataFrame => DataFrame, input: String,
      sep: String = " "): String = {
    val src = graph(input, sep)
    val res = df(src).persist(StorageLevel.MEMORY_ONLY)
    try {
      val rows = res.count()
      val cols = res.columns.mkString(",")
      GraphIO.save(res, out(name))
      require(rows > 0, s"$name produced no rows")
      s"rows=$rows cols=$cols"
    } finally {
      res.unpersist(blocking = false)
    }
  }

  // ---------------------------------------------------------------- graph algorithms

  private def wcc(): String = check("wcc", df => new WCC()
    .setPartitionNum(1)
    .setStorageLevel(StorageLevel.MEMORY_ONLY)
    .setPSPartitionNum(1)
    .transform(df), data("data/bc/karate_club_network.txt"))

  private def scc(): String = check("scc", df => new SCC()
    .setPartitionNum(1)
    .setStorageLevel(StorageLevel.MEMORY_ONLY)
    .setPSPartitionNum(1)
    .transform(df), data("data/bc/sccEdge"))

  private def pagerank(): String = check("pagerank", df => new PageRank()
    .setPartitionNum(1)
    .setStorageLevel(StorageLevel.MEMORY_ONLY)
    .setPSPartitionNum(1)
    .setApproNodeNum(100)
    .setTol(0.01f)
    .setResetProb(0.15f)
    .transform(df), data("data/bc/karate_club_network.txt"))

  private def sssp(): String = check("sssp", df => new SSSP()
    .setPartitionNum(1)
    .setStorageLevel(StorageLevel.MEMORY_ONLY)
    .setPSPartitionNum(1)
    .setSource(0)
    .transform(df), data("data/bc/karate_club_network.txt"))

  private def triangle(): String = {
    val input = data("data/bc/karate_club_network.txt")
    check("triangle", df => new TriangleCountingUndirected()
      .setPartitionNum(1)
      .setStorageLevel(StorageLevel.MEMORY_ONLY)
      .setBatchSize(1000)
      .setPullBatchSize(1000)
      .setDebugMode(false)
      .setBufferSize(10000)
      .setPSPartitionNum(1)
      .setInput(input)
      .setSrcNodeIndex(0)
      .setDstNodeIndex(1)
      .setDelimiter(" ")
      .transform(df), input)
  }

  private def kcore(): String = check("kcore", df => new KCore()
    .setPartitionNum(1)
    .setStorageLevel(StorageLevel.MEMORY_ONLY)
    .setPSPartitionNum(1)
    .transform(df), data("data/bc/karate_club_network.txt"))

  private def lpa(): String = check("lpa", df => new LPA()
    .setPartitionNum(1)
    .setStorageLevel(StorageLevel.MEMORY_ONLY)
    .setPSPartitionNum(1)
    .setMaxIteration(5)
    .setUseBalancePartition(true)
    .transform(df), data("data/bc/lpatest"))

  private def hindex(): String = check("hindex", df => new HIndex()
    .setPartitionNum(1)
    .setStorageLevel(StorageLevel.MEMORY_ONLY)
    .setPSPartitionNum(1)
    .transform(df), data("data/bc/karate_club_network.txt"))

  private def louvain(): String = check("louvain", df => new Louvain()
    .setPartitionNum(2)
    .setStorageLevel(StorageLevel.MEMORY_ONLY)
    .setNumFold(2)
    .setNumOpt(5)
    .setBatchSize(100)
    .setDebugMode(false)
    .setEps(0.0)
    .setBufferSize(100000)
    .setIsWeighted(false)
    .setPSPartitionNum(1)
    .transform(df), data("data/bc/karate_club_network.txt"))

  private def lcc(): String = {
    val input = data("data/bc/karate_club_network.txt")
    check("lcc-undirected", df => new LccUndirected()
      .setPartitionNum(1)
      .setStorageLevel(StorageLevel.MEMORY_ONLY)
      .setBatchSize(1000)
      .setPullBatchSize(1000)
      .setPSPartitionNum(1)
      .setInput(input)
      .setSrcNodeIndex(0)
      .setDstNodeIndex(1)
      .setDelimiter(" ")
      .transform(df), input)
  }

  private def kclique(): String = check("kclique", df => new KClique()
    .setPartitionNum(1)
    .setStorageLevel(StorageLevel.MEMORY_ONLY)
    .setPSPartitionNum(1)
    .setMaxK(3)
    .transform(df), data("data/bc/kcliqueTest"))

  // ---------------------------------------------------------------- graph embedding

  private def deepwalk(): String = {
    val input = data("data/bc/karate_club_network.txt")
    val df = GraphIO.load(input, isWeighted = false, srcIndex = 0, dstIndex = 1, weightIndex = 2)
    val deepwalk = new DeepWalkNoWeight()
      .setStorageLevel(StorageLevel.MEMORY_ONLY)
      .setPSPartitionNum(1)
      .setSrcNodeIdCol("src")
      .setDstNodeIdCol("dst")
      .setBatchSize(1000)
      .setWalkLength(3)
      .setPartitionNum(1)
      .setNeedReplicaEdge(true)
      .setUseEdgeBalancePartition(false)
      .setEpochNum(1)
    deepwalk.setOutputDir(out("deepwalk"))
    val paths = deepwalk.transform(df)
    val rows = paths.count()
    require(rows > 0, "deepwalk produced no walks")
    s"walks=$rows"
  }

  private def node2vec(): String = {
    val input = data("data/bc/karate_club_network.txt")
    val df = GraphIO.load(input, isWeighted = false, srcIndex = 0, dstIndex = 1, weightIndex = 2)
    val n2v = new Node2Vec()
      .setPSPartitionNum(1)
      .setPartitionNum(1)
      .setBatchSize(128)
      .setEpochNum(1)
      .setWalkLength(3)
      .setPValue(0.8)
      .setQValue(1.2)
      .setNeedReplicaEdge(true)
      .setIsTrunc(false)
      .setIsWeighted(false)
      .setTruncLength(100)
      .setUseBalancePartition(false)
      .setStorageLevel(StorageLevel.MEMORY_ONLY)
      .setCheckPoint(false)
    n2v.setOutputDir(out("node2vec"))
    val paths = n2v.transform(df)
    val rows = paths.count()
    require(rows > 0, "node2vec produced no walks")
    s"walks=$rows"
  }

  // ---------------------------------------------------------------- ANN

  private def hnsw(): String = {
    val vectorPath = data("data/ann/vectors.txt")
    val hnsw = new Hnsw()
      .setTopK(3)
      .setStorageLevel(StorageLevel.MEMORY_ONLY)
      .setPartitionNum(2)
      .setPSPartitionNum(1)
      .setIsInternal(false)
      .setQueryPath(data("data/ann/query.txt"))
      .setDisFunc("cosine-distance")
      .setItemSep(":")
      .setItemIdx(0)
      .setVecSep(" ")
      .setVecIdx(1)
      .setBatchSize(100)
      .setQueryPartitionNum(1)
      .setSheetsNum(1)
      .setM(4)
      .setEf(10)
      .setEfConstruction(10)
      .setMaxM(4)
      .setMaxM0(8)
      .setML(1.0 / Math.log(4))
    val df = DataUtils.loadVectors(ss, vectorPath, 2, ":", " ", 0, 1)
    val res = hnsw.transform(df)
    val rows = res.count()
    require(rows > 0, "hnsw produced no result")
    s"rows=$rows"
  }

  // ---------------------------------------------------------------- PS data plane

  /** Logistic regression on PSVector / PSMatrix: exercises the PS data plane end to end. */
  private def psLogisticRegression(): String = {
    val dim = 16
    val samples = 200
    // Two separable classes: a symmetric fixture would cancel the gradient on the first update
    // and leave the weights at zero, which says nothing about the data plane.
    val rows = (0 until samples).map { i =>
      val positive = i % 2 == 0
      val x = if (positive) {
        Array.tabulate(dim)(d => if (d < dim / 4) 1.0 else 0.0)
      } else {
        Array.tabulate(dim)(d => if (d >= dim / 4 && d < dim / 2) 1.0 else 0.0)
      }
      (x, if (positive) 1.0 else -1.0)
    }
    val psW = PSVector.dense(dim)
    val psG = PSVector.duplicate(psW)
    val iters = 3
    for (_ <- 1 to iters) {
      val localW = psW.pull().asInstanceOf[com.tencent.angel.ml.math2.vector.IntDoubleVector]
      rows.foreach { case (x, label) =>
        val v = VFactory.denseDoubleVector(x)
        val margin = localW.dot(v)
        val g = v.mul(-label * (1 - 1.0 / (1.0 + math.exp(-label * margin))))
        psG.increment(g)
      }
      VectorUtils.axpy(-0.1 / dim, psG, psW)
      psG.reset
    }
    val w = psW.pull().asInstanceOf[com.tencent.angel.ml.math2.vector.IntDoubleVector]
    require(w.norm() > 0, "weights were not updated by the PS vector updates")
    s"dim=$dim iters=$iters norm=${w.norm()}"
  }

  // ---------------------------------------------------------------- time series

  private def timeSeriesFeatures(): String = {
    val spark = ss
    import spark.implicits._
    val data = Seq(
      (1, Vectors.dense(1.0, 2.0, 3.0, 2.0, 1.0)),
      (2, Vectors.dense(5.0, 5.0, 4.0, 5.0, 5.0)),
      (3, Vectors.dense(0.0, 1.0, 0.0, 1.0, 0.0))).toDF("id", "series")
    val transformer = new TimeSeriesFeatures()
      .setSeriesColName("series")
      .setMaxBin(2)
      .setC3Lag(2)
    val out = transformer.transform(data)
    val rows = out.collect()
    val featureNames = out.columns.filterNot(c => c == "id" || c == "series")
    require(rows.length == 3, s"expected 3 rows, got ${rows.length}")
    require(featureNames.length >= 20,
      s"expected the full feature set, got ${featureNames.length}")
    rows.foreach { r: Row =>
      require(!r.getAs[Double]("lastLocationOfMaximum").isNaN,
        "lastLocationOfMaximum must be defined")
    }
    s"rows=${rows.length} features=${featureNames.length}"
  }

  private def cases: Seq[Case] = Seq(
    Case("wcc", "connected-component", () => wcc()),
    Case("scc", "connected-component", () => scc()),
    Case("pagerank", "rank", () => pagerank()),
    Case("sssp", "rank", () => sssp()),
    Case("kcore", "rank", () => kcore()),
    Case("hindex", "rank", () => hindex()),
    Case("triangle-counting", "statistics", () => triangle()),
    Case("lcc-undirected", "statistics", () => lcc()),
    Case("lpa", "community-detection", () => lpa()),
    Case("louvain", "community-detection", () => louvain()),
    Case("kclique", "cliques", () => kclique()),
    Case("deepwalk", "embedding", () => deepwalk()),
    Case("node2vec", "embedding", () => node2vec()),
    Case("hnsw", "ann", () => hnsw()),
    Case("ps-logistic-regression", "ps-data-plane", () => psLogisticRegression()),
    Case("time-series-features", "feature", () => timeSeriesFeatures()))

  test("every algorithm runs on a local cluster") {
    // Warm the session so the first case does not pay for SparkSession/PS start-up.
    require(sc != null && !sc.isStopped, "local cluster is not available")

    cases.foreach(runCase)

    val report = new PrintWriter(new File(outRoot, "summary.txt"))
    try {
      report.println("%-6s %-20s %-24s %8s  %s".format(
        "status", "family", "algorithm", "ms", "detail"))
      results.foreach { r =>
        report.println("%-6s %-20s %-24s %8d  %s".format(
          r.status, r.family, r.name, r.millis, r.detail))
      }
    } finally {
      report.close()
    }

    val failures = results.filter(_.status != "PASS")
    val summary = results.map(r => s"${r.status}\t${r.family}\t${r.name}\t${r.millis}ms\t${r.detail}")
      .mkString("\n")
    println(s"\n===== local cluster algorithm report =====\n$summary\n"
      + s"passed=${results.length - failures.length} failed=${failures.length} "
      + s"report=${new File(outRoot, "summary.txt").getPath}")

    assert(failures.isEmpty,
      s"${failures.length} of ${results.length} algorithms failed on the local cluster:\n"
        + failures.map(f => s"  ${f.name}: ${f.detail}").mkString("\n"))
    assert(results.length == cases.length, "every registered case must produce a result")
  }
}
