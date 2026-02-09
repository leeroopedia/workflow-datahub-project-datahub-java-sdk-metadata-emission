package io.datahub.examples.file;

import com.linkedin.common.FabricType;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.schema.SchemaMetadata;
import datahub.client.file.FileEmitter;
import datahub.client.file.FileEmitterConfig;
import datahub.event.MetadataChangeProposalWrapper;
import io.datahub.examples.common.MetadataHelper;
import java.io.File;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Demonstrates emitting metadata to a local JSON file using the File emitter.
 *
 * The File emitter writes MetadataChangeProposal events as a JSON array to a
 * local file. This file can later be ingested into DataHub using the Python
 * Metadata File source:
 *
 *   datahub ingest -c file-ingest-recipe.yml
 *
 * This approach is useful when systems producing metadata don't have direct
 * network access to DataHub GMS or Kafka.
 *
 * Usage:
 *   ./gradlew runFileExample
 *   ./gradlew runFileExample -Doutput.file=output/metadata.json
 */
public class FileEmitterExample {

    private static final Logger logger = LoggerFactory.getLogger(FileEmitterExample.class);

    public static void main(String[] args) throws Exception {
        String outputFile = System.getProperty("output.file", "output/metadata_output.json");

        // Ensure output directory exists
        File outputDir = new File(outputFile).getParentFile();
        if (outputDir != null && !outputDir.exists()) {
            outputDir.mkdirs();
        }

        logger.info("Starting File emitter example, writing to: {}", outputFile);

        // Step 1: Create the File emitter
        FileEmitter emitter = new FileEmitter(
                FileEmitterConfig.builder()
                        .fileName(outputFile)
                        .build());

        try {
            // Step 2: Emit metadata for several datasets
            String[][] datasets = {
                    {"bigquery", "analytics.user_events", "User clickstream and event data"},
                    {"bigquery", "analytics.page_views", "Page view tracking data"},
                    {"bigquery", "analytics.conversions", "Conversion funnel metrics"},
            };

            for (String[] dataset : datasets) {
                DatasetUrn datasetUrn = MetadataHelper.buildDatasetUrn(
                        dataset[0], dataset[1], FabricType.PROD);

                // Emit DatasetProperties
                DatasetProperties properties = MetadataHelper.buildDatasetProperties(dataset[2]);
                MetadataChangeProposalWrapper<?> propertiesMcp =
                        MetadataHelper.buildDatasetMcp(datasetUrn, properties);
                emitter.emit(propertiesMcp, null);
                logger.info("Wrote DatasetProperties for {}", datasetUrn);

                // Emit SchemaMetadata
                SchemaMetadata schema = MetadataHelper.buildSampleSchema(datasetUrn);
                MetadataChangeProposalWrapper<?> schemaMcp =
                        MetadataHelper.buildDatasetMcp(datasetUrn, schema);
                emitter.emit(schemaMcp, null);
                logger.info("Wrote SchemaMetadata for {}", datasetUrn);

                // Emit Ownership
                MetadataChangeProposalWrapper<?> ownershipMcp =
                        MetadataHelper.buildDatasetMcp(datasetUrn,
                                MetadataHelper.buildOwnership("analytics_team"));
                emitter.emit(ownershipMcp, null);
                logger.info("Wrote Ownership for {}", datasetUrn);
            }
        } finally {
            // Step 3: Close emitter to finalize JSON output (writes closing bracket)
            emitter.close();
            logger.info("File emitter closed. Output written to: {}", outputFile);
        }

        logger.info("File emitter example completed successfully");
        logger.info("To ingest this file into DataHub, create a recipe:");
        logger.info("  source:");
        logger.info("    type: file");
        logger.info("    config:");
        logger.info("      filename: {}", outputFile);
    }
}
