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
package com.tencent.angel.spark.ml.time_series.feature

import org.apache.spark.ml.linalg.Vectors
import org.scalatest.funsuite.AnyFunSuite

/**
  * Location features are normalised by the series length, so the last occurrence of the i-th
  * element is `i / size`. Implementing it as `1 - firstLocation(reverse)` returned
  * `(size - i) / size`, off by one position.
  */
class TimeSeriesFeatureUdfsSuite extends AnyFunSuite {

  private def close(a: Double, b: Double): Boolean = math.abs(a - b) < 1e-9

  test("first and last location of the maximum") {
    val v = Vectors.dense(1.0, 3.0, 2.0)
    assert(close(TimeSeriesFeatureFunctions.getFirstLocationOfMaximum(v), 1.0 / 3))
    assert(close(TimeSeriesFeatureFunctions.getLastLocationOfMaximum(v), 1.0 / 3))
  }

  test("last location of the maximum at the end of the series") {
    val v = Vectors.dense(1.0, 2.0, 3.0)
    assert(close(TimeSeriesFeatureFunctions.getFirstLocationOfMaximum(v), 2.0 / 3))
    // 1 - firstLocation(reverse) used to give 1.0 here.
    assert(close(TimeSeriesFeatureFunctions.getLastLocationOfMaximum(v), 2.0 / 3))
  }

  test("last location of the maximum with ties picks the last occurrence") {
    val v = Vectors.dense(3.0, 1.0, 3.0)
    assert(close(TimeSeriesFeatureFunctions.getFirstLocationOfMaximum(v), 0.0))
    assert(close(TimeSeriesFeatureFunctions.getLastLocationOfMaximum(v), 2.0 / 3))
  }

  test("first and last location of the minimum") {
    val v = Vectors.dense(3.0, 2.0, 1.0)
    assert(close(TimeSeriesFeatureFunctions.getFirstLocationOfMinimum(v), 2.0 / 3))
    assert(close(TimeSeriesFeatureFunctions.getLastLocationOfMinimum(v), 2.0 / 3))

    val head = Vectors.dense(1.0, 2.0, 3.0)
    assert(close(TimeSeriesFeatureFunctions.getFirstLocationOfMinimum(head), 0.0))
    // 1 - firstLocation(reverse) used to give 1.0 / 3 here.
    assert(close(TimeSeriesFeatureFunctions.getLastLocationOfMinimum(head), 0.0))
  }

  test("single element series reports position zero") {
    val v = Vectors.dense(7.0)
    assert(close(TimeSeriesFeatureFunctions.getLastLocationOfMaximum(v), 0.0))
    assert(close(TimeSeriesFeatureFunctions.getLastLocationOfMinimum(v), 0.0))
  }
}
