package com.tencent.angel.client.embedded;

import org.apache.hadoop.conf.Configuration;
import org.junit.Test;

import java.io.IOException;

import static org.junit.Assert.fail;

public class AngelEmbeddedClientTest {

  @Test(timeout = 30000)
  public void updateMasterFailsWhenMasterNeverBecomesReachable() throws Exception {
    AngelEmbeddedClient client = new AngelEmbeddedClient(new Configuration());
    try {
      client.updateMaster(1);
      fail("updateMaster must report a timeout instead of returning with master == null");
    } catch (IOException expected) {
      org.junit.Assert.assertEquals("wait for master location timeout", expected.getMessage());
    }
  }
}
