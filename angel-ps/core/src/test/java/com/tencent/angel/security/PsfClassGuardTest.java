package com.tencent.angel.security;

import com.tencent.angel.conf.AngelConf;
import com.tencent.angel.ml.matrix.psf.get.base.GetFunc;
import com.tencent.angel.ml.matrix.psf.get.base.GetResult;
import com.tencent.angel.ml.matrix.psf.get.base.PartitionGetParam;
import com.tencent.angel.ml.matrix.psf.get.base.PartitionGetResult;
import com.tencent.angel.ml.matrix.psf.update.base.PartitionUpdateParam;
import com.tencent.angel.ml.matrix.psf.update.base.UpdateFunc;
import com.tencent.angel.ps.PSContext;
import com.tencent.angel.ps.server.data.handler.PSFGetHandler;
import com.tencent.angel.ps.server.data.handler.PSFUpdateHandler;
import com.tencent.angel.ps.server.data.request.GetUDFRequest;
import com.tencent.angel.ps.server.data.request.UpdateUDFRequest;
import org.apache.hadoop.conf.Configuration;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The PSF class name arrives on the data plane wire. By default any GetFunc/UpdateFunc is
 * accepted (user PSFs live in arbitrary packages), but an operator can pin the allowed
 * implementations with {@link AngelConf#ANGEL_PSF_ALLOWED_CLASSES}.
 */
public class PsfClassGuardTest {

  @Test
  public void psfAllowListIsOptIn() throws Exception {
    Configuration open = new Configuration();
    RpcClassGuard.checkPsfClass(SampleGetFunc.class.getName(), open, GetFunc.class);

    Configuration pinned = new Configuration();
    pinned.setStrings(AngelConf.ANGEL_PSF_ALLOWED_CLASSES, AllowedGetFunc.class.getName());
    RpcClassGuard.checkPsfClass(AllowedGetFunc.class.getName(), pinned, GetFunc.class);
    try {
      RpcClassGuard.checkPsfClass(SampleGetFunc.class.getName(), pinned, GetFunc.class);
      fail("a PSF that is not in the configured allow list must be rejected");
    } catch (ClassNotFoundException expected) {
      assertTrue(expected.getMessage().contains("not allowed"));
    }
    try {
      RpcClassGuard.checkPsfClass(SampleGetFunc.class.getName(), pinned, UpdateFunc.class);
      fail("a GetFunc must not be accepted where an UpdateFunc is required");
    } catch (ClassNotFoundException expected) {
      // expected
    }
  }

  @Test
  public void handlersRejectPsfOutsideAllowListBeforeInstantiation() throws Exception {
    Configuration conf = new Configuration();
    conf.setStrings(AngelConf.ANGEL_PSF_ALLOWED_CLASSES, AllowedGetFunc.class.getName());
    PSContext context = mock(PSContext.class);
    when(context.getConf()).thenReturn(conf);
    when(context.getMetricsEnable()).thenReturn(false);

    PSFGetHandler getHandler = new PSFGetHandler(context);
    try {
      getHandler.handle(null, new GetUDFRequest(ExplodingGetFunc.class.getName(), null, null));
      fail("a PSF outside the allow list must not be instantiated");
    } catch (ClassNotFoundException expected) {
      // expected
    }

    PSFUpdateHandler updateHandler = new PSFUpdateHandler(context);
    try {
      updateHandler.handle(null, new UpdateUDFRequest(ExplodingUpdateFunc.class.getName(), null));
      fail("a PSF outside the allow list must not be instantiated");
    } catch (ClassNotFoundException expected) {
      // expected
    }
  }

  public static class SampleGetFunc extends GetFunc {
    public SampleGetFunc() {
      super(null);
    }

    @Override
    public PartitionGetResult partitionGet(PartitionGetParam partParam) {
      return null;
    }

    @Override
    public GetResult merge(List<PartitionGetResult> partResults) {
      return null;
    }
  }

  public static class AllowedGetFunc extends SampleGetFunc {
  }

  public static class ExplodingGetFunc extends GetFunc {
    public ExplodingGetFunc() {
      super(null);
      throw new AssertionError("constructor must not run for a rejected PSF");
    }

    @Override
    public PartitionGetResult partitionGet(PartitionGetParam partParam) {
      return null;
    }

    @Override
    public GetResult merge(List<PartitionGetResult> partResults) {
      return null;
    }
  }

  public static class ExplodingUpdateFunc extends UpdateFunc {
    public ExplodingUpdateFunc() {
      super(null);
      throw new AssertionError("constructor must not run for a rejected PSF");
    }

    @Override
    public void partitionUpdate(PartitionUpdateParam partParam) {
    }
  }
}
