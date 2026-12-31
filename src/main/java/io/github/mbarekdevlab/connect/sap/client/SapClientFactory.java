package io.github.mbarekdevlab.connect.sap.client;

import io.github.mbarekdevlab.connect.sap.config.SapSourceConfig;
import org.apache.kafka.connect.errors.ConnectException;

/** Constructs the configured {@link SapClient} adapter for a running {@code SourceTask}. */
public final class SapClientFactory {
  private SapClientFactory() {}

  public static SapClient create(SapSourceConfig config) {
    String mode = config.sapClientMode();
    if ("mock".equals(mode)) {
      return new MockSapClient(
          config.sapSystemId(),
          config.sapClientNumber(),
          config.mockSeedRecords(),
          config.mockPoisonEveryN(),
          config.mockTransientFailureEveryN(),
          config.pollIntervalMs());
    }
    throw new ConnectException("Unsupported sap.client.mode '" + mode + "'.");
  }
}
