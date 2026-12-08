package com.tencent.angel.security;

import com.tencent.angel.common.location.Location;

/**
 * Rules applied to PS registrations arriving on the Master RPC interface.
 *
 * <p>A PS attempt is allowed to repeat the same registration (the heartbeat path resends
 * PSCOMMAND_REGISTER), but it must never be able to replace an address that was already
 * advertised to clients.</p>
 */
public final class PsRegistrationGuard {
  private PsRegistrationGuard() {
  }

  public static boolean conflicts(Location registered, Location requested) {
    if (registered == null || requested == null) {
      return false;
    }
    return !(registered.getIp().equals(requested.getIp())
        && registered.getPort() == requested.getPort());
  }

  public static boolean sourceMatches(String remoteAddress, Location advertised,
      boolean strict) {
    if (!strict) {
      return true;
    }
    String remoteIp = extractRemoteIp(remoteAddress);
    return remoteIp == null || sameHost(remoteIp, advertised.getIp());
  }

  public static String extractRemoteIp(String remote) {
    if (remote == null || remote.trim().isEmpty()) {
      return null;
    }
    String value = remote.trim();
    if (value.startsWith("/")) {
      value = value.substring(1);
    }
    if (value.startsWith("[")) {
      // RFC 3986 form: [2001:db8::1]:54321
      int close = value.indexOf(']');
      if (close < 0) {
        return null;
      }
      String host = value.substring(1, close);
      return host.isEmpty() ? null : host;
    }
    int colons = countChar(value, ':');
    // "10.0.0.1:54321" has one separator, a full unbracketed IPv6 address plus port has eight
    // colons (e.g. 0:0:0:0:0:0:0:1:54321). A bare compressed IPv6 address such as fe80::1 must
    // be kept as is.
    int colon = value.lastIndexOf(':');
    if (colon > 0 && (colons == 1 || colons >= 7)) {
      value = value.substring(0, colon);
    }
    return value.isEmpty() ? null : value;
  }

  private static int countChar(String value, char c) {
    int count = 0;
    for (int i = 0; i < value.length(); i++) {
      if (value.charAt(i) == c) {
        count++;
      }
    }
    return count;
  }

  private static boolean sameHost(String left, String right) {
    if (left == null || right == null) {
      return false;
    }
    return left.equals(right) || left.equalsIgnoreCase(right)
        || (isLoopback(left) && isLoopback(right));
  }

  private static boolean isLoopback(String host) {
    return "127.0.0.1".equals(host) || "localhost".equalsIgnoreCase(host)
        || "0:0:0:0:0:0:0:1".equals(host) || "::1".equals(host);
  }
}
