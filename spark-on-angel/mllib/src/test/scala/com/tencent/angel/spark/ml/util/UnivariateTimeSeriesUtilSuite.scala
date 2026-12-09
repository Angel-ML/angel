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
package com.tencent.angel.spark.ml.util

import org.apache.spark.ml.linalg.DenseVector
import org.scalatest.funsuite.AnyFunSuite

/**
  * Boundary behaviour of the univariate time series helpers used by the time series features.
  */
class UnivariateTimeSeriesUtilSuite extends AnyFunSuite {

  private def dense(values: Double*): DenseVector = new DenseVector(values.toArray)

  test("fillNearest fills a NaN at the head of the series") {
    // The scan used to start at index 1, so the first element was never revisited.
    val filled = UnivariateTimeSeriesUtil.fillNearest(dense(Double.NaN, 1.0, 2.0))
    assert(filled.toArray.sameElements(Array(1.0, 1.0, 2.0)))
  }

  test("fillNearest keeps the nearest neighbour semantics") {
    // Two leading NaNs are closer to the value on their left, the trailing one to the right.
    val filled = UnivariateTimeSeriesUtil.fillNearest(dense(1.0, Double.NaN, Double.NaN, 4.0))
    assert(filled.toArray.sameElements(Array(1.0, 1.0, 4.0, 4.0)))
  }

  test("fillNearest still rejects an all-NaN series") {
    intercept[Exception] {
      UnivariateTimeSeriesUtil.fillNearest(dense(Double.NaN, Double.NaN))
    }
  }

  test("trimTrailing keeps the last valid element") {
    // copyOfRange(0, lastNotNaN) dropped the last point and `end > 0` dropped a lone first point.
    assert(UnivariateTimeSeriesUtil.trimTrailing(dense(1.0, 2.0, Double.NaN))
      .toArray.sameElements(Array(1.0, 2.0)))
    assert(UnivariateTimeSeriesUtil.trimTrailing(dense(1.0, Double.NaN, Double.NaN))
      .toArray.sameElements(Array(1.0)))
    // Only the tail is trimmed, leading NaNs are kept.
    val head = UnivariateTimeSeriesUtil.trimTrailing(dense(Double.NaN, Double.NaN, 3.0))
    assert(head.size == 3)
    assert(head(0).isNaN && head(1).isNaN)
    assert(head(2) == 3.0)
  }

  test("trimTrailing returns an empty vector when everything is NaN") {
    assert(UnivariateTimeSeriesUtil.trimTrailing(dense(Double.NaN, Double.NaN)).size == 0)
  }

  test("upsample places the samples at the requested phase") {
    val up = UnivariateTimeSeriesUtil.upsample(dense(1.0, 2.0), 2, phase = 1)
    assert(up.size == 4)
    assert(up(1) == 1.0)
    assert(up(3) == 2.0)
    assert(up(0).isNaN && up(2).isNaN)
  }

  test("upsample rejects a phase that does not fit into one period") {
    // phase >= n wrote past the end of the result array (ArrayIndexOutOfBoundsException).
    val e = intercept[IllegalArgumentException] {
      UnivariateTimeSeriesUtil.upsample(dense(1.0, 2.0), 2, phase = 2)
    }
    assert(e.getMessage.contains("phase"))
  }

  test("upsample rejects a non positive factor") {
    intercept[IllegalArgumentException] {
      UnivariateTimeSeriesUtil.upsample(dense(1.0, 2.0), 0)
    }
  }
}
