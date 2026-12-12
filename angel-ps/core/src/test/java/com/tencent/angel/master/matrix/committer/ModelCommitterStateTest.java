package com.tencent.angel.master.matrix.committer;

import com.tencent.angel.conf.AngelConf;
import com.tencent.angel.master.app.AMContext;
import com.tencent.angel.model.MatrixLoadContext;
import com.tencent.angel.model.MatrixSaveContext;
import com.tencent.angel.model.ModelLoadContext;
import com.tencent.angel.model.ModelSaveContext;
import com.tencent.angel.model.SaveState;
import com.tencent.angel.model.SaveTriggerMode;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.yarn.api.records.ApplicationId;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Regression tests for the request bookkeeping of the model loader / saver. Request ids start
 * at 0, so every "is a request running" check must compare against the idle sentinel (-1)
 * instead of "&gt; 0".
 */
public class ModelCommitterStateTest {
  private AMContext context;
  private AMModelLoader loader;
  private AMModelSaver saver;

  @Before
  public void setUp() {
    Configuration conf = new Configuration();
    conf.setBoolean(AngelConf.ANGEL_SAVE_MODEL_EPOCH_TIGGER_ENABLE,
        AngelConf.DEFAULT_ANGEL_SAVE_MODEL_EPOCH_TIGGER_ENABLE);
    context = mock(AMContext.class);
    when(context.getConf()).thenReturn(conf);
    when(context.getApplicationId()).thenReturn(ApplicationId.newInstance(1, 1));
    loader = new AMModelLoader(context);
    saver = new AMModelSaver(context);
  }

  @After
  public void tearDown() throws Exception {
    saver.serviceStop();
  }

  @Test
  public void firstLoadRequestMarksLoaderBusy() throws Exception {
    int requestId = loader.load(new ModelLoadContext());
    assertEquals("the first request id is a valid (non sentinel) id", 0, requestId);
    assertTrue("a load with request id 0 is still a running load", loader.isLoading());

    try {
      loader.load(new ModelLoadContext());
      fail("a concurrent load must be rejected, including for the very first request id");
    } catch (IllegalStateException expected) {
      assertTrue(expected.getMessage().contains("Angel is loading now"));
    }
  }

  @Test
  public void failedLoadReleasesLoader() throws Exception {
    setIntField(loader, "loadRequestIdGen", 1);
    ModelLoadContext bad = new ModelLoadContext("file:///nonexistent-angel-model-"
        + UUID.randomUUID(), Collections.singletonList(new MatrixLoadContext("no-such-matrix")));
    try {
      loader.load(bad);
      fail("a load that cannot be split must fail");
    } catch (Exception expected) {
      // expected: there is no such matrix
    }
    assertFalse("a failed load must not leave the loader busy forever", loader.isLoading());
  }

  @Test
  public void dispatcherSurvivesFailingSaveRequest() throws Exception {
    ModelSaveContext saveContext = new ModelSaveContext(
        "file:///tmp/angel-saver-test-" + UUID.randomUUID());
    saveContext.addMatrix(new MatrixSaveContext("no-such-matrix"));
    int requestId = saver.save(saveContext, SaveTriggerMode.USER_TRIGGER);

    saver.serviceStart();

    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
    while (System.nanoTime() < deadline) {
      SaveState state = saver.getModelSaveResult(requestId).getState();
      if (state == SaveState.FAILED) {
        break;
      }
      Thread.sleep(50);
    }
    assertEquals("the failing request must be reported instead of staying INIT forever",
        SaveState.FAILED, saver.getModelSaveResult(requestId).getState());
    assertNotNull(saver.getModelSaveResult(requestId).getMessage());

    Field dispatcherField = AMModelSaver.class.getDeclaredField("dispatcher");
    dispatcherField.setAccessible(true);
    Thread dispatcher = (Thread) dispatcherField.get(saver);
    assertNotNull(dispatcher);
    assertTrue("one failing save request must not kill the save dispatcher",
        dispatcher.isAlive());

    // A second request must still be picked up by the (still alive) dispatcher.
    ModelSaveContext second = new ModelSaveContext(
        "file:///tmp/angel-saver-test-" + UUID.randomUUID());
    second.addMatrix(new MatrixSaveContext("no-such-matrix"));
    int secondId = saver.save(second, SaveTriggerMode.USER_TRIGGER);
    deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
    while (System.nanoTime() < deadline
        && saver.getModelSaveResult(secondId).getState() != SaveState.FAILED) {
      Thread.sleep(50);
    }
    assertEquals(SaveState.FAILED, saver.getModelSaveResult(secondId).getState());
  }

  private static void setIntField(Object target, String name, int value) throws Exception {
    Field field = findField(target.getClass(), name);
    field.setAccessible(true);
    Field modifiers = Field.class.getDeclaredField("modifiers");
    modifiers.setAccessible(true);
    modifiers.setInt(field, field.getModifiers() & ~Modifier.FINAL);
    field.setInt(target, value);
  }

  private static Field findField(Class<?> type, String name) throws NoSuchFieldException {
    for (Class<?> current = type; current != null; current = current.getSuperclass()) {
      try {
        return current.getDeclaredField(name);
      } catch (NoSuchFieldException ignored) {
        // keep walking up the hierarchy
      }
    }
    throw new NoSuchFieldException(name);
  }
}
