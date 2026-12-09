package com.tencent.angel.graph.data;

import it.unimi.dsi.fastutil.ints.Int2ObjectOpenHashMap;
import org.junit.Test;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;

/**
 * {@code TypeNeighbors.deepClone()} returned its own backing map instead of a cloned
 * {@code TypeNeighbors}.
 *
 * <p>Every PS storage that holds elements clones them with
 * {@code (IElement) element.deepClone()} (see {@code ElementElementMapStorage.deepClone} and
 * {@code IntElementMapStorage.deepClone}), so any matrix of {@code TypeNeighbors} threw
 * {@link ClassCastException} instead of producing a copy.</p>
 */
public class TypeNeighborsDeepCloneTest {

  private static Int2ObjectOpenHashMap<long[]> fixture() {
    Int2ObjectOpenHashMap<long[]> map = new Int2ObjectOpenHashMap<>();
    map.put(1, new long[]{10L, 11L});
    map.put(2, new long[]{20L});
    return map;
  }

  @Test
  public void testDeepCloneReturnsTypeNeighbors() {
    TypeNeighbors neighbors = new TypeNeighbors(fixture());

    Object clone = neighbors.deepClone();

    assertTrue("deepClone must return a TypeNeighbors, got "
        + (clone == null ? "null" : clone.getClass().getName()), clone instanceof TypeNeighbors);
  }

  @Test
  public void testDeepCloneCopiesContent() {
    TypeNeighbors neighbors = new TypeNeighbors(fixture());

    TypeNeighbors clone = (TypeNeighbors) neighbors.deepClone();

    assertEquals(2, clone.getTypeNeighbors().size());
    assertArrayEquals(new long[]{10L, 11L}, clone.getTypeNeighbors().get(1));
    assertArrayEquals(new long[]{20L}, clone.getTypeNeighbors().get(2));
  }

  @Test
  public void testDeepCloneIsIndependent() {
    TypeNeighbors neighbors = new TypeNeighbors(fixture());
    TypeNeighbors clone = (TypeNeighbors) neighbors.deepClone();

    assertNotSame(neighbors.getTypeNeighbors(), clone.getTypeNeighbors());
    neighbors.getTypeNeighbors().get(1)[0] = 99L;

    assertEquals(10L, clone.getTypeNeighbors().get(1)[0]);
  }
}
