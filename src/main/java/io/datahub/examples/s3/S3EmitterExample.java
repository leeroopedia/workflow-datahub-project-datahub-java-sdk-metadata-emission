package io.datahub.examples.s3;

import com.linkedin.common.FabricType;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.dataset.DatasetProperties;
import datahub.client.s3.S3Emitter;
import datahub.client.s3.S3EmitterConfig;
import datahub.event.MetadataChangeProposalWrapper;
import io.datahub.examples.common.MetadataHelper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Demonstrates emitting metadata to Amazon S3 using the S3 emitter.
 *
 * The S3 emitter buffers MetadataChangeProposal events into a local temporary
 * file (as JSON), then uploads the file to an S3 bucket on close(). The
 * uploaded file can later be ingested into DataHub using the Metadata File source.
 *
 * Prerequisites:
 *   - AWS credentials configured (via env vars, IAM role, or profile)
 *   - Target S3 bucket must exist with write permissions
 *
 * Usage:
 *   ./gradlew runS3Example -Ds3.bucket=my-datahub-metadata -Ds3.region=us-east-1
 *   ./gradlew runS3Example -Ds3.bucket=my-bucket -Ds3.region=us-west-2 -Ds3.prefix=datahub/staging
 */
public class S3EmitterExample {

    private static final Logger logger = LoggerFactory.getLogger(S3EmitterExample.class);

    public static void main(String[] args) throws Exception {
        String bucketName = System.getProperty("s3.bucket", "my-datahub-metadata-bucket");
        String region = System.getProperty("s3.region", "us-east-1");
        String pathPrefix = System.getProperty("s3.prefix", "datahub/mcps");

        logger.info("Starting S3 emitter example");
        logger.info("  Bucket: {}", bucketName);
        logger.info("  Region: {}", region);
        logger.info("  Path prefix: {}", pathPrefix);

        // Step 1: Build S3 emitter configuration
        // Uses default AWS credential chain (env vars, instance profile, etc.)
        S3EmitterConfig config = S3EmitterConfig.builder()
                .bucketName(bucketName)
                .region(region)
                .pathPrefix(pathPrefix)
                .build();

        // Step 2: Create the S3 emitter (allocates a temp file)
        try (S3Emitter emitter = new S3Emitter(config)) {

            // Step 3: Emit metadata events (buffered to temp file)
            DatasetUrn datasetUrn = MetadataHelper.buildDatasetUrn(
                    "redshift", "data_warehouse.fact_orders", FabricType.PROD);

            DatasetProperties properties = MetadataHelper.buildDatasetProperties(
                    "Fact table containing all customer orders with enriched dimensions");
            MetadataChangeProposalWrapper<?> mcp =
                    MetadataHelper.buildDatasetMcp(datasetUrn, properties);

            logger.info("Buffering metadata for {}...", datasetUrn);
            emitter.emit(mcp, null);

            MetadataChangeProposalWrapper<?> ownershipMcp =
                    MetadataHelper.buildDatasetMcp(datasetUrn,
                            MetadataHelper.buildOwnership("data_platform_team"));
            emitter.emit(ownershipMcp, null);
            logger.info("Buffered {} metadata events", 2);

            // Step 4: Close triggers upload to S3 and temp file cleanup
            logger.info("Closing emitter (uploading to S3)...");
        }

        logger.info("S3 emitter example completed successfully");
        logger.info("File uploaded to s3://{}/{}/", bucketName, pathPrefix);
    }
}
