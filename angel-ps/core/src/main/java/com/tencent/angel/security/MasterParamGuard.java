package com.tencent.angel.security;

import com.tencent.angel.conf.AngelConf;
import com.tencent.angel.protobuf.generated.MLProtos.Pair;
import org.apache.hadoop.conf.Configuration;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Restricts what the {@code setParams} Master RPC may write into the Master configuration.
 *
 * <p>{@code setParams} is unauthenticated and used to pass the user task class before
 * {@code start}. Without a guard it can rewrite the configuration keys that back the model path,
 * class allow lists and PS registration checks, which would disable all of them.</p>
 */
public final class MasterParamGuard {
  private static final String SECURITY_PREFIX = "angel.security.";

  private static final Set<String> PROTECTED_KEYS = new HashSet<>(Arrays.asList(
      AngelConf.ANGEL_MODEL_PATH_ALLOWED_ROOTS,
      AngelConf.ANGEL_MODEL_FORMAT_ALLOWED_CLASSES,
      AngelConf.ANGEL_PSF_ALLOWED_CLASSES,
      AngelConf.ANGEL_RPC_ALLOWED_PROTOCOLS,
      AngelConf.ANGEL_PS_REGISTER_STRICT,
      AngelConf.ANGEL_PS_REGISTER_SOURCE_CHECK,
      AngelConf.ANGEL_MODEL_OWNER_CHECK,
      AngelConf.ANGEL_MODEL_SAFE_OVERWRITE,
      AngelConf.ANGEL_JOB_OUTPUT_PATH_DELETEONEXIST,
      AngelConf.USER_NAME));

  private MasterParamGuard() {
  }

  /**
   * Validates every pair first, then applies all of them; a rejected batch changes nothing.
   *
   * @throws IllegalArgumentException if a key is protected
   */
  public static void apply(Configuration conf, List<Pair> kvs) {
    if (kvs == null) {
      return;
    }
    for (Pair kv : kvs) {
      validate(kv.getKey());
    }
    for (Pair kv : kvs) {
      conf.set(kv.getKey(), kv.getValue());
    }
  }

  public static void validate(String key) {
    if (key == null) {
      throw new IllegalArgumentException("setParams: parameter key is null");
    }
    String trimmed = key.trim();
    if (PROTECTED_KEYS.contains(trimmed) || trimmed.startsWith(SECURITY_PREFIX)) {
      throw new IllegalArgumentException("setParams: parameter " + trimmed
          + " controls a security guard and cannot be set through setParams");
    }
  }
}
