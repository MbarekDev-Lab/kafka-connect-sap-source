package io.github.mbarekdevlab.connect.sap.client;

import io.github.mbarekdevlab.connect.sap.domain.SapCursor;
import io.github.mbarekdevlab.connect.sap.domain.SapError;
import io.github.mbarekdevlab.connect.sap.domain.SapObject;

/**
 * Port abstraction separating Kafka Connect lifecycle from the SAP transport.
 *
 * <p>Production adapters implement this interface for:
 * <ul>
 *   <li>SAP JCo / RFC ({@code CDHDR} / {@code CDPOS} / custom delta function modules)
 *   <li>SAP IDoc listener / staging queue
 *   <li>SAP OData delta-token services (S/4HANA Cloud)
 * </ul>
 */
public interface SapClient extends AutoCloseable {

  sealed interface FetchResult {
    record Success(FetchBatch batch) implements FetchResult {}

    record Failure(SapError error) implements FetchResult {}
  }

  FetchResult fetchChanges(SapObject sapObject, SapCursor afterCursor, int maxBatchSize);

  @Override
  default void close() {}
}
