package com.tencent.angel.graph.client.psf.sample;

import com.tencent.angel.graph.data.AliasTable;
import com.tencent.angel.graph.data.LongNeighbor;
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import java.util.Random;
import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Sampling must draw {@code count} <em>independent</em> neighbours per call.
 *
 * <p>Both weighted samplers receive a {@code seed} and used to build a fresh {@code Random} on
 * every draw:</p>
 *
 * <pre>
 *   while (sampleNeighborsList.size() &lt; count) {
 *     int selected = aliasTableSampling(nodeNeighbors.length, aliasTable, seed);
 *   }
 * </pre>
 *
 * <p>Because the seed never changes inside the loop, every draw restarted the generator and
 * produced the same index: a request for k neighbours returned the same neighbour k times. The
 * same defect exists in {@code rejectSampling}. These tests describe the behaviour a caller
 * expects (a real sample of size k) and stay deterministic through the seed argument.</p>
 */
public class AliasTableSamplingTest {

  /** Uniform alias table: accept is 1 everywhere, so the drawn index is returned as is. */
  private static AliasTable uniformTable(int len) {
    float[] accept = new float[len];
    int[] alias = new int[len];
    for (int i = 0; i < len; i++) {
      accept[i] = 1.0f;
      alias[i] = i;
    }
    return new AliasTable(accept, alias);
  }

  @Test
  public void testAliasTableSamplingReturnsDistinctNeighbours() {
    long[] neighbours = new long[]{10L, 11L, 12L, 13L};
    long[] sampled =
        SampleUtils.aliasTableSampling(neighbours, uniformTable(neighbours.length), 4, 12345L);

    assertEquals("must return exactly count samples", 4, sampled.length);
    LongOpenHashSet distinct = new LongOpenHashSet(sampled);
    assertTrue("a 4-of-4 weighted sample over 4 neighbours must not repeat one id, got "
        + distinct.size() + " distinct values", distinct.size() > 1);
  }

  @Test
  public void testAliasTableSamplingDrawsFromWholeTable() {
    int len = 8;
    long[] neighbours = new long[len];
    for (int i = 0; i < len; i++) {
      neighbours[i] = 100L + i;
    }

    LongOpenHashSet seen = new LongOpenHashSet();
    for (int round = 0; round < 100; round++) {
      // A different seed per round: the point is that inside one call all draws are
      // independent, so a large number of rounds must cover every neighbour.
      long[] sampled =
          SampleUtils.aliasTableSampling(neighbours, uniformTable(len), len, 1000L + round);
      for (long id : sampled) {
        seen.add(id);
      }
    }

    assertEquals("uniform sampling over 800 draws must reach all 8 neighbours, got " + seen.size(),
        len, seen.size());
  }

  @Test
  public void testAliasTableSamplingIsReproducibleForSameSeed() {
    long[] neighbours = new long[]{10L, 11L, 12L, 13L, 14L};
    long[] first =
        SampleUtils.aliasTableSampling(neighbours, uniformTable(neighbours.length), 3, 7L);
    long[] second =
        SampleUtils.aliasTableSampling(neighbours, uniformTable(neighbours.length), 3, 7L);
    assertArrayEquals("the same seed must produce the same sample", first, second);
  }

  /**
   * The same defect in the rejection sampler, on the typed entry point that the sample PSFs use.
   */
  @Test
  public void testRejectSamplingReturnsDistinctNeighbours() {
    long[] neighbours = new long[]{10L, 11L, 12L, 13L};
    LongNeighbor sampled = (LongNeighbor) SampleUtils.rejectSampling(new LongNeighbor(neighbours),
        new int[4], new int[4], 4, new float[]{1.0f, 1.0f, 1.0f, 1.0f}, 54321L)._1();

    assertEquals("must return exactly count samples", 4, sampled.getNodeIds().length);
    LongOpenHashSet distinct = new LongOpenHashSet(sampled.getNodeIds());
    assertTrue("a 4-of-4 rejection sample over 4 neighbours must not repeat one id, got "
        + distinct.size() + " distinct values", distinct.size() > 1);
  }

  /**
   * Compatibility lock for count == 1.
   *
   * <p>Before the fix every draw rebuilt {@code new Random(seed)}, so the <em>first</em> draw of a
   * loop was exactly {@code new Random(seed).nextInt(len)}. The fix keeps that first draw as is
   * and only lets the generator advance for the 2nd..k-th draw, so a caller that samples one
   * neighbour per node - the common case - obtains the very same neighbour as before.</p>
   */
  @Test
  public void testSingleAliasTableSampleMatchesLegacyDraw() {
    int len = 8;
    long[] neighbours = new long[len];
    for (int i = 0; i < len; i++) {
      neighbours[i] = 100L + i;
    }
    long seed = 20240101L;
    int legacyIndex = new Random(seed).nextInt(len);

    long[] sampled = SampleUtils.aliasTableSampling(neighbours, uniformTable(len), 1, seed);
    assertEquals("count == 1 must return the legacy draw", neighbours[legacyIndex], sampled[0]);
    assertEquals("the single draw kernel must stay the legacy one",
        legacyIndex, SampleUtils.aliasTableSampling(len, uniformTable(len), seed));
  }

  @Test
  public void testSingleRejectionSampleMatchesLegacyDraw() {
    int len = 8;
    long[] neighbours = new long[len];
    for (int i = 0; i < len; i++) {
      neighbours[i] = 100L + i;
    }
    long seed = 20240101L;
    float[] weights = new float[len];
    for (int i = 0; i < len; i++) {
      weights[i] = 1.0f;
    }
    int legacyIndex = new Random(seed).nextInt(len);

    assertEquals("count == 1 must return the legacy draw", neighbours[legacyIndex],
        SampleUtils.rejectSampling(neighbours, weights, 1, seed)[0]);
    assertEquals("the single draw kernel must stay the legacy one",
        legacyIndex, SampleUtils.rejectSampling(len, weights, seed));
  }
}
