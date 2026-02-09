package io.datahub.examples.rest;

import com.linkedin.common.FabricType;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.schema.SchemaMetadata;
import datahub.client.Callback;
import datahub.client.MetadataWriteResponse;
import datahub.client.rest.RestEmitter;
import datahub.event.MetadataChangeProposalWrapper;
import io.datahub.examples.common.MetadataHelper;
import java.util.concurrent.Future;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Demonstrates emitting metadata to DataHub via the REST emitter.
 *
 * The REST emitter sends MetadataChangeProposal events over HTTP to the
 * DataHub GMS (Generalized Metadata Service) endpoint. It supports both
 * blocking (Future.get()) and non-blocking (Callback) emission patterns.
 *
 * Usage:
 *   ./gradlew runRestExample
 *   ./gradlew runRestExample -Ddatahub.server=http://localhost:8080
 *   ./gradlew runRestExample -Ddatahub.server=http://localhost:8080 -Ddatahub.token=YOUR_TOKEN
 */
public class RestEmitterExample {

    private static final Logger logger = LoggerFactory.getLogger(RestEmitterExample.class);

    public static void main(String[] args) throws Exception {
        String server = System.getProperty("datahub.server", "http://localhost:8080");
        String token = System.getProperty("datahub.token", null);

        logger.info("Starting REST emitter example against server: {}", server);

        // Step 1: Create the REST emitter using the fluent builder
        try (RestEmitter emitter = RestEmitter.create(b -> {
            b.server(server);
            if (token != null) {
                b.token(token);
            }
        })) {

            // Step 2: Test connection to DataHub GMS
            logger.info("Testing connection to DataHub...");
            boolean connected = emitter.testConnection();
            if (!connected) {
                logger.error("Failed to connect to DataHub at {}. Is GMS running?", server);
                return;
            }
            logger.info("Successfully connected to DataHub");

            // Step 3: Construct a dataset URN and metadata aspects
            DatasetUrn datasetUrn = MetadataHelper.buildDatasetUrn(
                    "mysql", "analytics_db.user_profiles", FabricType.PROD);

            // Emit DatasetProperties (blocking)
            DatasetProperties properties = MetadataHelper.buildDatasetProperties(
                    "Core user profile dataset containing demographic and account information.");
            MetadataChangeProposalWrapper<?> propertiesMcp =
                    MetadataHelper.buildDatasetMcp(datasetUrn, properties);

            logger.info("Emitting DatasetProperties for {} (blocking)...", datasetUrn);
            Future<MetadataWriteResponse> future = emitter.emit(propertiesMcp, null);
            MetadataWriteResponse response = future.get();
            logger.info("DatasetProperties emission result: success={}", response.isSuccess());

            // Emit SchemaMetadata (non-blocking with callback)
            SchemaMetadata schema = MetadataHelper.buildSampleSchema(datasetUrn);
            MetadataChangeProposalWrapper<?> schemaMcp =
                    MetadataHelper.buildDatasetMcp(datasetUrn, schema);

            logger.info("Emitting SchemaMetadata for {} (non-blocking)...", datasetUrn);
            emitter.emit(schemaMcp, new Callback() {
                @Override
                public void onCompletion(MetadataWriteResponse resp) {
                    if (resp != null && resp.isSuccess()) {
                        logger.info("SchemaMetadata emitted successfully for {}", datasetUrn);
                    } else {
                        logger.warn("SchemaMetadata emission returned non-success for {}", datasetUrn);
                    }
                }

                @Override
                public void onFailure(Throwable exception) {
                    logger.error("SchemaMetadata emission failed for {}: {}",
                            datasetUrn, exception.getMessage());
                }
            });

            // Emit Ownership
            MetadataChangeProposalWrapper<?> ownershipMcp =
                    MetadataHelper.buildDatasetMcp(datasetUrn,
                            MetadataHelper.buildOwnership("data_engineering_team"));

            logger.info("Emitting Ownership for {}...", datasetUrn);
            MetadataWriteResponse ownershipResp = emitter.emit(ownershipMcp, null).get();
            logger.info("Ownership emission result: success={}", ownershipResp.isSuccess());

            // Allow async callbacks to complete
            Thread.sleep(2000);
            logger.info("REST emitter example completed successfully");
        }
    }
}
