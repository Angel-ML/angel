/*
 * Tencent is pleased to support the open source community by making Angel available.
 *
 * Copyright (C) 2017-2018 THL A29 Limited, a Tencent company. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License. You may obtain a copy of the License at
 *
 * https://opensource.org/licenses/Apache-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 *
 */

package com.tencent.angel.spark.context

import com.tencent.angel.spark.PSFunSuite

import scala.collection.mutable

/** Regression tests for the shutdown path of the SONA driver context. */
class AngelPSContextLifecycleSuite extends PSFunSuite {

  test("releaseMatrices visits every id although destroy removes entries") {
    val matrices = mutable.Map(1 -> "a", 2 -> "b", 3 -> "c", 4 -> "d")
    val visited = mutable.ArrayBuffer.empty[Int]

    AngelPSContext.releaseMatrices(matrices, (id: Int) => {
      visited += id
      matrices.remove(id)
    })

    assert(visited.sorted === Seq(1, 2, 3, 4), "iterating the live map must not skip matrices")
    assert(matrices.isEmpty)
  }

  test("releaseMatrices keeps releasing after one matrix fails") {
    val matrices = mutable.Map(1 -> "a", 2 -> "b", 3 -> "c")
    val visited = mutable.ArrayBuffer.empty[Int]

    AngelPSContext.releaseMatrices(matrices, (id: Int) => {
      visited += id
      matrices.remove(id)
      if (id == 2) throw new IllegalStateException("release failed")
    })

    assert(visited.sorted === Seq(1, 2, 3))
    assert(matrices.isEmpty, "a failing matrix must not block the release of the others")
  }
}
