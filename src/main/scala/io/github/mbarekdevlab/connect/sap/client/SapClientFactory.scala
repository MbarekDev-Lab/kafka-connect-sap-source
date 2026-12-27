package io.github.mbarekdevlab.connect.sap.client

import io.github.mbarekdevlab.connect.sap.config.SapSourceConfig
import org.apache.kafka.connect.errors.ConnectException

/** Constructs the configured [[SapClient]] adapter for a running `SourceTask`. */
object SapClientFactory:
  def create(config: SapSourceConfig): SapClient =
    config.sapClientMode match
      case "mock" =>
        new MockSapClient(
          sapSystemId = config.sapSystemId,
          sapClientNumber = config.sapClientNumber,
          seedRecordsPerObject = config.mockSeedRecords,
          poisonEveryN = config.mockPoisonEveryN,
          transientFailureEveryN = config.mockTransientFailureEveryN,
          liveEventIntervalMs = config.pollIntervalMs
        )
      case other =>
        throw new ConnectException(s"Unsupported sap.client.mode '$other'.")
