package com.tencent.angel.graph.data;

import com.tencent.angel.ps.storage.vector.element.ByteArrayElement;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.HashMap;
import java.util.Map;
import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

/**
 * Round-trip test for {@link MultiGraphNode} with named alias tables.
 *
 * <p>{@code deserialize} rebuilt the tables with {@code aliasTables.put(...)}, but the field is
 * only created by {@code setAliasTables(String, AliasTable)}; a node created by the no-arg
 * constructor (the way every deserializer instantiates it) left it null, so restoring a node
 * with alias tables threw {@link NullPointerException}. The element itself was also read back
 * with {@code deserializeObject} although it had been written with {@code serialize}.</p>
 */
public class MultiGraphNodeSerdeTest {

  private static Map<String, Neighbor> neighborMap(long[] ids) {
    Map<String, Neighbor> neighbors = new HashMap<>();
    neighbors.put("u", new LongNeighbor(ids));
    return neighbors;
  }

  private static MultiGraphNode nodeWithAliasTables() {
    MultiGraphNode node = new MultiGraphNode(new ByteArrayElement(new byte[]{1, 2}),
        neighborMap(new long[]{1L, 2L}));
    node.setKeyType(FeatureKeyType.LONG);
    node.setAliasTables("u", new AliasTable(new float[]{0.0f, 1.0f}, new int[]{1, 0}));
    return node;
  }

  @Test
  public void testAliasTablesSurviveRoundTrip() {
    MultiGraphNode node = nodeWithAliasTables();

    ByteBuf buf = Unpooled.buffer(node.bufferLen() + 64);
    try {
      node.serialize(buf);
      MultiGraphNode copy = new MultiGraphNode();
      copy.deserialize(buf);

      Map<String, AliasTable> restored = copy.getAliasTables();
      assertNotNull("alias tables must be restored", restored);
      assertEquals("table count", 1, restored.size());
      assertArrayEquals("accept", new float[]{0.0f, 1.0f},
          restored.get("u").getAccept(), 0.0f);
      assertArrayEquals("alias", new int[]{1, 0}, restored.get("u").getAlias());
    } finally {
      buf.release();
    }
  }

  @Test
  public void testNodeWithoutAliasTablesStillRestores() {
    MultiGraphNode node = new MultiGraphNode(new ByteArrayElement(new byte[]{1}),
        neighborMap(new long[]{7L}));
    node.setKeyType(FeatureKeyType.LONG);

    ByteBuf buf = Unpooled.buffer(node.bufferLen() + 64);
    try {
      node.serialize(buf);
      MultiGraphNode copy = new MultiGraphNode();
      copy.deserialize(buf);

      assertArrayEquals("neighbours", new long[]{7L},
          ((LongNeighbor) copy.getNeighbors("u")).getNodeIds());
    } finally {
      buf.release();
    }
  }
}
