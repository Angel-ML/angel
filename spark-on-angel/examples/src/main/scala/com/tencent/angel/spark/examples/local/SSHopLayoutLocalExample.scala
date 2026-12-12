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

import com.tencent.angel.spark.context.PSContext
import com.tencent.angel.spark.ml.core.ArgsUtil
import com.tencent.angel.spark.ml.graph.algo.statistics.hoplayout.SSHopLayout
import com.tencent.angel.spark.ml.graph.utils.GraphIO
import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.storage.StorageLevel

object SSHopLayoutLocalExample {
  
  def main(args: Array[String]): Unit = {
    
    val params = ArgsUtil.parse(args)
    val mode = params.getOrElse("mode", "local")
    val sc = start(mode)
    
    // Small default so the example finishes quickly on a laptop; pass -input for a real graph.
    val input = params.getOrElse("input", "data/bc/karate_club_network.txt")
    val srcNode = params.getOrElse("source", "0").toLong
    val ccInfoPath = params.getOrElse("ccInfoPath", "data/bc/label")
    // The bundled graph is a single connected component, so no cc label file is needed; with
    // matching-by-label the algorithm would keep iterating over nodes it can never label.
    val isSingleCC = params.getOrElse("isSingleCC", "true").toBoolean
    val partitionNum = params.getOrElse("partitionNum", "2").toInt
    val storageLevel = StorageLevel.fromString(params.getOrElse("storageLevel", "MEMORY_ONLY"))
    val batchSize = params.getOrElse("batchSize", "10000").toInt
    val output = params.getOrElse("output", "model/sshoplayout")
    val srcIndex = params.getOrElse("src", "0").toInt
    val dstIndex = params.getOrElse("dst", "1").toInt
    val psPartitionNum = params.getOrElse("psPartitionNum",
      sc.getConf.get("spark.ps.instances", "10")).toInt
    val useBalancePartition = params.getOrElse("useBalancePartition", "false").toBoolean
    
    val cpDir = "cp"
    sc.setCheckpointDir(cpDir)
    
    val sep = params.getOrElse("sep", "space") match {
      case "space" => " "
      case "comma" => ","
      case "tab" => "\t"
    }
    
    val sshl = new SSHopLayout()
      .setPartitionNum(partitionNum)
      .setStorageLevel(storageLevel)
      .setPSPartitionNum(psPartitionNum)
      .setSource(srcNode)
      .setSingleCC(isSingleCC)
      .setCCInfoPath(ccInfoPath)
      .setUseBalancePartition(useBalancePartition)
    
    val df = GraphIO.load(input, isWeighted = false, srcIndex, dstIndex, sep = sep)

    //collect app name and data size

    val mapping = sshl.transform(df)
    GraphIO.save(mapping, output)
    stop()
  }
  
  
  def start(mode: String): SparkContext = {
    val conf = new SparkConf()
    
    // Add jvm parameters for executors
    var executorJvmOptions = conf.get("spark.executor.extraJavaOptions", "")
    executorJvmOptions += " -XX:ConcGCThreads=4 -XX:ParallelGCThreads=4 -Xss4M "
    conf.set("spark.executor.extraJavaOptions", executorJvmOptions)
    println(s"executorJvmOptions = ${executorJvmOptions}")
    
    conf.setMaster(mode)
    conf.setAppName("sshl")
    val sc = new SparkContext(conf)
    //PSContext.getOrCreate(sc)
    sc
  }
  
  def stop(): Unit = {
    PSContext.stop()
    SparkContext.getOrCreate().stop()
  }
}
