package com.tencent.angel.graph.data;

import com.tencent.angel.ps.storage.vector.element.ByteArrayElement;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

/**
 * Round-trip tests for {@link GraphNode}.
 *
 * <p>Two independent defects are pinned here:</p>
 * <ul>
 *   <li>the alias table was <b>written</b> with {@code aliasTable.serialize(ByteBuf)} (payload
 *       only) but <b>read</b> with {@code ByteBufSerdeUtils.deserializeObject}, which first reads
 *       a UTF-8 class name. The first four bytes of the accept array were therefore consumed as
 *       a string length, so any node carrying an alias table could not be restored.</li>
 *   <li>the stream form read {@code edgeFeatures[i].deserialize(input)} without creating the
 *       element, unlike the {@code ByteBuf} form, so loading a model with edge features from a
 *       checkpoint threw {@link NullPointerException}.</li>
 * </ul>
 */
public class GraphNodeSerdeTest {

  /** accept[0] == 0 also makes the old bytes-as-class-name misread cheap (length 0). */
  private static AliasTable aliasTable() {
    return new AliasTable(new float[]{0.0f, 1.0f}, new int[]{1, 0});
  }

  private static GraphNode nodeWithAliasTable() {
    return new GraphNode(new ByteArrayElement(new byte[]{1, 2, 3}),
        new LongNeighbor(new long[]{1L, 2L}), new int[]{0, 1}, new int[]{0, 0}, null,
        new float[]{0.5f, 0.5f}, new float[]{1.0f, 2.0f}, aliasTable());
  }

  @Test
  public void testAliasTableSurvivesByteBufRoundTrip() {
    GraphNode node = nodeWithAliasTable();
    node.setKeyType(FeatureKeyType.LONG);

    ByteBuf buf = Unpooled.buffer(node.bufferLen());
    try {
      node.serialize(buf);
      GraphNode copy = new GraphNode();
      copy.deserialize(buf);

      assertNotNull("alias table must be restored", copy.getAliasTable());
      assertArrayEquals("accept", new float[]{0.0f, 1.0f}, copy.getAliasTable().getAccept(), 0.0f);
      assertArrayEquals("alias", new int[]{1, 0}, copy.getAliasTable().getAlias());
      assertArrayEquals("neighbours", new long[]{1L, 2L},
          ((LongNeighbor) copy.getNeighbors()).getNodeIds());
    } finally {
      buf.release();
    }
  }

  @Test
  public void testNodeWithoutAliasTableStillRestores() {
    GraphNode node = new GraphNode(new ByteArrayElement(new byte[]{1}), new LongNeighbor(
        new long[]{5L}), null, null, null, null, null);
    node.setKeyType(FeatureKeyType.LONG);

    ByteBuf buf = Unpooled.buffer(node.bufferLen());
    try {
      node.serialize(buf);
      GraphNode copy = new GraphNode();
      copy.deserialize(buf);

      assertEquals("no alias table expected", null, copy.getAliasTable());
      assertArrayEquals("neighbours", new long[]{5L},
          ((LongNeighbor) copy.getNeighbors()).getNodeIds());
    } finally {
      buf.release();
    }
  }

  @Test
  public void testEdgeFeaturesSurviveStreamRoundTrip() throws IOException {
    GraphNode node = new GraphNode(new ByteArrayElement(new byte[]{1}),
        new LongNeighbor(new long[]{1L, 2L}), null, null,
        new Feature[]{new Feature(new float[]{1.5f, 2.5f}), new Feature(new float[]{3.5f})},
        null, null);
    node.setKeyType(FeatureKeyType.LONG);

    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(bytes);
    node.serialize(out);
    out.flush();

    GraphNode copy = new GraphNode();
    copy.deserialize(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));

    assertNotNull("edge features must be restored", copy.getEdgeFeatures());
    assertEquals("edge feature count", 2, copy.getEdgeFeatures().length);
    assertArrayEquals("first edge feature", new float[]{1.5f, 2.5f},
        copy.getEdgeFeatures()[0].getDense(), 0.0f);
    assertArrayEquals("second edge feature", new float[]{3.5f},
        copy.getEdgeFeatures()[1].getDense(), 0.0f);
  }
}
