package io.datahub.examples.kafka;

import com.linkedin.common.FabricType;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.dataset.DatasetProperties;
import datahub.client.Callback;
import datahub.client.MetadataWriteResponse;
import datahub.client.kafka.KafkaEmitter;
import datahub.client.kafka.KafkaEmitterConfig;
import datahub.event.MetadataChangeProposalWrapper;
import io.datahub.examples.common.MetadataHelper;
import java.util.concurrent.Future;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Demonstrates emitting metadata to DataHub via the Kafka emitter.
 *
 * The Kafka emitter publishes MetadataChangeProposal events directly to the
 * Kafka topic that DataHub consumes (MetadataChangeProposal_v1). This is
 * useful when you want to decouple metadata producers from GMS availability,
 * or when throughput matters more than synchronous acknowledgement.
 *
 * Prerequisites:
 *   - Kafka broker running (default: localhost:9092)
 *   - Schema Registry running (default: http://localhost:8081)
 *
 * Usage:
 *   ./gradlew runKafkaExample
 *   ./gradlew runKafkaExample -Dkafka.bootstrap=localhost:9092 -Dkafka.schema.registry=http://localhost:8081
 */
public class KafkaEmitterExample {

    private static final Logger logger = LoggerFactory.getLogger(KafkaEmitterExample.class);

    public static void main(String[] args) throws Exception {
        String bootstrap = System.getProperty("kafka.bootstrap", "localhost:9092");
        String schemaRegistry = System.getProperty("kafka.schema.registry", "http://localhost:8081");

        logger.info("Starting Kafka emitter example");
        logger.info("  Kafka bootstrap: {}", bootstrap);
        logger.info("  Schema registry: {}", schemaRegistry);

        // Step 1: Build the Kafka emitter configuration
        KafkaEmitterConfig config = KafkaEmitterConfig.builder()
                .bootstrap(bootstrap)
                .schemaRegistryUrl(schemaRegistry)
                .build();

        // Step 2: Create the Kafka emitter
        try (KafkaEmitter emitter = new KafkaEmitter(config)) {

            // Step 3: Verify Kafka connectivity
            logger.info("Testing Kafka connection...");
            boolean connected = emitter.testConnection();
            if (!connected) {
                logger.error("Failed to connect to Kafka at {}. Is the broker running?", bootstrap);
                return;
            }
            logger.info("Successfully connected to Kafka");

            // Step 4: Build and emit metadata for multiple datasets
            String[] datasetNames = {
                    "warehouse.orders",
                    "warehouse.customers",
                    "warehouse.products"
            };

            for (String datasetName : datasetNames) {
                DatasetUrn datasetUrn = MetadataHelper.buildDatasetUrn(
                        "snowflake", datasetName, FabricType.PROD);

                DatasetProperties properties = MetadataHelper.buildDatasetProperties(
                        "Dataset: " + datasetName + " in the analytics warehouse");

                MetadataChangeProposalWrapper<?> mcp =
                        MetadataHelper.buildDatasetMcp(datasetUrn, properties);

                logger.info("Emitting metadata for {} via Kafka...", datasetUrn);
                Future<MetadataWriteResponse> future = emitter.emit(mcp, new Callback() {
                    @Override
                    public void onCompletion(MetadataWriteResponse response) {
                        if (response.isSuccess()) {
                            logger.info("Kafka emission succeeded for {}", datasetUrn);
                        } else {
                            logger.warn("Kafka emission returned non-success for {}", datasetUrn);
                        }
                    }

                    @Override
                    public void onFailure(Throwable exception) {
                        logger.error("Kafka emission failed for {}: {}",
                                datasetUrn, exception.getMessage());
                    }
                });
            }

            // Allow async sends to complete
            Thread.sleep(3000);
            logger.info("Kafka emitter example completed successfully");
        }
    }
}
