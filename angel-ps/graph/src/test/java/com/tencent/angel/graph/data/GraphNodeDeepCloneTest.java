package com.tencent.angel.graph.data;

import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;

/**
 * {@code GraphNode.deepClone()} must copy the labelled-edge arrays into their own clones.
 *
 * <p>The copy of {@code trainEdgeLabels} was routed into {@code cloneTrainEdges} instead of
 * {@code cloneTrainEdgeLabels}, so a node that carries train edge labels either threw
 * {@link ArrayStoreException} (when {@code trainEdges} existed, i.e. the destination was a
 * {@code long[]}) or {@link NullPointerException} (when it did not), and the cloned labels
 * stayed all zero.</p>
 */
public class GraphNodeDeepCloneTest {

  @Test
  public void testDeepCloneCopiesTrainEdgeLabels() {
    GraphNode node = new GraphNode(null, new LongNeighbor(new long[]{1L, 2L}), null, null, null,
        null, null, null, new long[]{100L}, null, new int[]{7, 8}, null);

    GraphNode clone = node.deepClone();

    assertArrayEquals("cloned train edges", new long[]{100L}, clone.getTrainEdges());
    assertArrayEquals("cloned train edge labels", new int[]{7, 8}, clone.getTrainEdgeLabels());
    assertNotSame(node.getTrainEdgeLabels(), clone.getTrainEdgeLabels());
  }

  @Test
  public void testDeepCloneCopiesTrainEdgeLabelsWithoutTrainEdges() {
    // validEdges is null as well, so the destination of the buggy arraycopy was null.
    GraphNode node = new GraphNode(null, new LongNeighbor(new long[]{1L}), null, null, null, null,
        null, null, null, null, new int[]{3}, null);

    GraphNode clone = node.deepClone();

    assertArrayEquals("cloned train edge labels", new int[]{3}, clone.getTrainEdgeLabels());
  }

  @Test
  public void testDeepCloneIsIndependent() {
    GraphNode node = new GraphNode(null, new LongNeighbor(new long[]{1L, 2L}), null, null, null,
        null, null, null, new long[]{100L}, null, new int[]{7, 8}, null);
    GraphNode clone = node.deepClone();

    node.getTrainEdgeLabels()[0] = 99;
    node.getTrainEdges()[0] = 999L;

    assertEquals(7, clone.getTrainEdgeLabels()[0]);
    assertEquals(100L, clone.getTrainEdges()[0]);
  }

  @Test
  public void testDeepCloneKeepsNullLabelsNull() {
    GraphNode node = new GraphNode(null, new LongNeighbor(new long[]{1L}));
    GraphNode clone = node.deepClone();
    assertEquals(null, clone.getTrainEdgeLabels());
    assertEquals(null, clone.getValidEdgeLabels());
  }
}
