package io.datahub.examples.common;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.FabricType;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.CorpuserUrn;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.schema.BooleanType;
import com.linkedin.schema.DateType;
import com.linkedin.schema.NumberType;
import com.linkedin.schema.OtherSchema;
import com.linkedin.schema.SchemaField;
import com.linkedin.schema.SchemaFieldArray;
import com.linkedin.schema.SchemaFieldDataType;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.schema.StringType;
import datahub.event.MetadataChangeProposalWrapper;

/**
 * Utility class for constructing common DataHub metadata aspects and
 * MetadataChangeProposalWrapper objects. Demonstrates typical patterns
 * used when emitting metadata through the Java SDK.
 */
public final class MetadataHelper {

    private MetadataHelper() {
        // Utility class
    }

    /**
     * Builds a dataset URN from platform, dataset name, and environment.
     *
     * @param platform    e.g. "mysql", "bigquery", "snowflake"
     * @param datasetName fully qualified dataset name, e.g. "mydb.users"
     * @param env         fabric type, e.g. FabricType.PROD
     * @return DatasetUrn
     */
    public static DatasetUrn buildDatasetUrn(String platform, String datasetName, FabricType env) {
        return new DatasetUrn(new DataPlatformUrn(platform), datasetName, env);
    }

    /**
     * Creates a DatasetProperties aspect with a description and custom properties.
     */
    public static DatasetProperties buildDatasetProperties(String description) {
        return new DatasetProperties().setDescription(description);
    }

    /**
     * Creates a simple SchemaMetadata aspect for a dataset with sample fields.
     * This demonstrates how to define schema fields with various data types.
     */
    public static SchemaMetadata buildSampleSchema(DatasetUrn datasetUrn) {
        SchemaFieldArray fields = new SchemaFieldArray();

        fields.add(new SchemaField()
                .setFieldPath("id")
                .setType(new SchemaFieldDataType().setType(SchemaFieldDataType.Type.create(new NumberType())))
                .setNativeDataType("BIGINT")
                .setDescription("Primary key identifier"));

        fields.add(new SchemaField()
                .setFieldPath("name")
                .setType(new SchemaFieldDataType().setType(SchemaFieldDataType.Type.create(new StringType())))
                .setNativeDataType("VARCHAR(255)")
                .setDescription("User display name"));

        fields.add(new SchemaField()
                .setFieldPath("email")
                .setType(new SchemaFieldDataType().setType(SchemaFieldDataType.Type.create(new StringType())))
                .setNativeDataType("VARCHAR(320)")
                .setDescription("User email address"));

        fields.add(new SchemaField()
                .setFieldPath("created_at")
                .setType(new SchemaFieldDataType().setType(SchemaFieldDataType.Type.create(new DateType())))
                .setNativeDataType("TIMESTAMP")
                .setDescription("Account creation timestamp"));

        fields.add(new SchemaField()
                .setFieldPath("is_active")
                .setType(new SchemaFieldDataType().setType(SchemaFieldDataType.Type.create(new BooleanType())))
                .setNativeDataType("BOOLEAN")
                .setDescription("Whether the account is active"));

        return new SchemaMetadata()
                .setSchemaName(datasetUrn.getDatasetNameEntity())
                .setPlatform(datasetUrn.getPlatformEntity())
                .setVersion(0)
                .setHash("")
                .setPlatformSchema(SchemaMetadata.PlatformSchema.create(new OtherSchema().setRawSchema("")))
                .setFields(fields);
    }

    /**
     * Creates an Ownership aspect assigning a single corporate user as owner.
     *
     * @param ownerUsername the corporate user login, e.g. "jdoe"
     */
    public static Ownership buildOwnership(String ownerUsername) {
        Owner owner = new Owner()
                .setOwner(new CorpuserUrn(ownerUsername))
                .setType(OwnershipType.DATAOWNER);
        return new Ownership().setOwners(new OwnerArray(owner));
    }

    /**
     * Creates an AuditStamp with the current time and a given actor.
     */
    public static AuditStamp buildAuditStamp(String actorUsername) {
        return new AuditStamp()
                .setTime(System.currentTimeMillis())
                .setActor(new CorpuserUrn(actorUsername));
    }

    /**
     * Builds a MetadataChangeProposalWrapper for upserting a dataset aspect.
     *
     * @param datasetUrn the target dataset URN
     * @param aspect     the aspect to upsert (e.g. DatasetProperties, SchemaMetadata)
     * @return MetadataChangeProposalWrapper ready for emission
     */
    public static <T extends com.linkedin.data.template.DataTemplate> MetadataChangeProposalWrapper<T> buildDatasetMcp(
            DatasetUrn datasetUrn, T aspect) {
        return MetadataChangeProposalWrapper.builder()
                .entityType("dataset")
                .entityUrn(datasetUrn.toString())
                .upsert()
                .aspect(aspect)
                .build();
    }
}
