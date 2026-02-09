# DataHub Java SDK Metadata Emission

> Programmatic metadata emission to DataHub from Java applications using the V1 SDK emitter library.

## Overview

### What is this?

This repository provides working examples of how to send metadata to [DataHub](https://datahubproject.io/) from Java applications using the DataHub Java SDK (V1). It covers all four emitter backends — REST, Kafka, File, and S3 — so you can choose the transport that fits your infrastructure.

### Why use this?

If you need to push metadata to DataHub from a JVM-based system — a CI/CD pipeline, a custom orchestrator, a data processing job — the Java SDK gives you direct, programmatic control over what metadata gets emitted and when. Without it, you'd need to write raw HTTP calls against the GMS API or set up Python-based ingestion, neither of which integrates naturally into Java codebases.

### When to use this?

Use this workflow when you:

- Run Java/Kotlin/Scala applications that produce metadata about datasets, pipelines, or services
- Need to emit metadata from CI/CD pipelines or build tools running on the JVM
- Want fine-grained control over MetadataChangeProposal construction
- Need to emit metadata via Kafka for high-throughput or decoupled architectures
- Operate in air-gapped environments where writing to file/S3 and ingesting later is the only option

**Example use cases:**
- A Spark job emitting lineage and schema metadata after processing
- A CI pipeline registering dataset schema changes on every deploy
- A data quality framework publishing validation results as DataHub metadata
- An ETL tool writing metadata to S3 for batch ingestion into DataHub

---

## Quick Start

### Prerequisites

- Java 11+
- Gradle 7+ (or use the provided `./gradlew` wrapper)
- A running DataHub instance (for REST/Kafka examples). [Quickstart guide](https://datahubproject.io/docs/quickstart)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-datahub-project-datahub-java-sdk-metadata-emission.git
cd workflow-datahub-project-datahub-java-sdk-metadata-emission
```

### Basic Usage

The fastest way to see the SDK in action is the **File emitter** — it requires no running DataHub instance:

```bash
./gradlew runFileExample
```

This writes metadata to `output/metadata_output.json`. To emit metadata to a running DataHub GMS:

```bash
./gradlew runRestExample -Ddatahub.server=http://localhost:8080
```

---

## Project Structure

```
workflow-datahub-project-datahub-java-sdk-metadata-emission/
├── README.md
├── build.gradle                        # Gradle build with DataHub SDK dependency
├── settings.gradle
├── config/
│   ├── rest-emitter.properties         # REST emitter configuration reference
│   ├── kafka-emitter.properties        # Kafka emitter configuration reference
│   └── file-ingest-recipe.yml          # Recipe for ingesting file emitter output
├── src/main/java/io/datahub/examples/
│   ├── common/
│   │   └── MetadataHelper.java         # Shared utilities for building URNs and aspects
│   ├── rest/
│   │   └── RestEmitterExample.java     # REST emitter: HTTP to GMS
│   ├── kafka/
│   │   └── KafkaEmitterExample.java    # Kafka emitter: direct to Kafka topic
│   ├── file/
│   │   └── FileEmitterExample.java     # File emitter: write JSON locally
│   └── s3/
│       └── S3EmitterExample.java       # S3 emitter: upload JSON to S3
├── src/main/resources/
│   └── logback.xml                     # Logging configuration
├── scripts/
│   ├── run-rest-example.sh             # Shell helper for REST example
│   └── run-file-example.sh             # Shell helper for File example
├── output/                             # File emitter output directory
└── .gitignore
```

**Why this structure?** Each emitter type has its own package under `src/main/java/.../examples/`, making it easy to find and adapt the example that matches your transport. Shared metadata construction logic lives in `common/` to avoid duplication. Configuration files in `config/` serve as a reference for each emitter's options.

---

## Configuration

### REST Emitter

| Parameter | System Property | Default | Description |
|-----------|----------------|---------|-------------|
| Server URL | `-Ddatahub.server` | `http://localhost:8080` | DataHub GMS endpoint |
| Auth Token | `-Ddatahub.token` | (none) | Bearer token for authenticated deployments |
| Timeout | `timeoutSec` | `10` | HTTP request timeout in seconds |
| Max Retries | `maxRetries` | `0` | Number of retries on failure |
| Disable SSL | `disableSslVerification` | `false` | Skip SSL cert verification |

### Kafka Emitter

| Parameter | System Property | Default | Description |
|-----------|----------------|---------|-------------|
| Bootstrap Servers | `-Dkafka.bootstrap` | `localhost:9092` | Kafka broker addresses |
| Schema Registry | `-Dkafka.schema.registry` | `http://localhost:8081` | Confluent Schema Registry URL |
| Topic | (code) | `MetadataChangeProposal_v1` | Target Kafka topic |

### File Emitter

| Parameter | System Property | Default | Description |
|-----------|----------------|---------|-------------|
| Output File | `-Doutput.file` | `output/metadata_output.json` | Path to output JSON file |

### S3 Emitter

| Parameter | System Property | Default | Description |
|-----------|----------------|---------|-------------|
| Bucket Name | `-Ds3.bucket` | `my-datahub-metadata-bucket` | Target S3 bucket |
| Region | `-Ds3.region` | `us-east-1` | AWS region |
| Path Prefix | `-Ds3.prefix` | `datahub/mcps` | S3 key prefix |

---

## Detailed Usage

### Step-by-Step Guide

The workflow follows five steps, regardless of which emitter you use:

#### 1. Add SDK Dependency

The `build.gradle` declares the dependency:

```gradle
implementation 'io.acryl:datahub-client:0.14.1'
```

For Maven projects:

```xml
<dependency>
    <groupId>io.acryl</groupId>
    <artifactId>datahub-client</artifactId>
    <version>0.14.1</version>
</dependency>
```

#### 2. Create an Emitter Instance

```java
// REST (most common)
RestEmitter emitter = RestEmitter.create(b -> b.server("http://localhost:8080"));

// Kafka (high-throughput, decoupled)
KafkaEmitter emitter = new KafkaEmitter(KafkaEmitterConfig.builder()
    .bootstrap("localhost:9092")
    .schemaRegistryUrl("http://localhost:8081")
    .build());

// File (offline / air-gapped)
FileEmitter emitter = new FileEmitter(FileEmitterConfig.builder()
    .fileName("output.json")
    .build());

// S3 (cloud storage)
S3Emitter emitter = new S3Emitter(S3EmitterConfig.builder()
    .bucketName("my-bucket")
    .region("us-east-1")
    .build());
```

#### 3. Construct MetadataChangeProposals (MCPs)

```java
MetadataChangeProposalWrapper<?> mcp = MetadataChangeProposalWrapper.builder()
    .entityType("dataset")
    .entityUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,mydb.users,PROD)")
    .upsert()
    .aspect(new DatasetProperties().setDescription("User profiles table"))
    .build();
```

#### 4. Emit Metadata Events

```java
// Blocking
MetadataWriteResponse response = emitter.emit(mcp, null).get();

// Non-blocking with callback
emitter.emit(mcp, new Callback() {
    @Override
    public void onCompletion(MetadataWriteResponse response) {
        System.out.println("Success: " + response.isSuccess());
    }
    @Override
    public void onFailure(Throwable exception) {
        System.err.println("Failed: " + exception.getMessage());
    }
});
```

#### 5. Close the Emitter

```java
emitter.close();
// Or use try-with-resources (recommended)
```

### Running the Examples

```bash
# REST emitter (requires running DataHub)
./gradlew runRestExample
./gradlew runRestExample -Ddatahub.server=http://my-datahub:8080 -Ddatahub.token=mytoken

# Kafka emitter (requires running Kafka + Schema Registry)
./gradlew runKafkaExample
./gradlew runKafkaExample -Dkafka.bootstrap=broker:9092

# File emitter (no external dependencies)
./gradlew runFileExample
./gradlew runFileExample -Doutput.file=my-metadata.json

# S3 emitter (requires AWS credentials)
./gradlew runS3Example -Ds3.bucket=my-bucket -Ds3.region=us-west-2

# Or use the shell scripts
./scripts/run-rest-example.sh http://localhost:8080 my-token
./scripts/run-file-example.sh --ingest
```

### Ingesting File Emitter Output

After running the File emitter, ingest the JSON into DataHub:

```bash
pip install acryl-datahub
datahub ingest -c config/file-ingest-recipe.yml
```

---

## Development

### Building

```bash
./gradlew build
```

### Adapting for Your Use Case

1. Copy the example closest to your transport (e.g., `RestEmitterExample.java`)
2. Modify `MetadataHelper.java` to build the aspects you need
3. Update `build.gradle` if you need additional DataHub model dependencies

### Common Aspects

| Aspect Class | Description |
|-------------|-------------|
| `DatasetProperties` | Dataset description and custom properties |
| `SchemaMetadata` | Column names, types, and descriptions |
| `Ownership` | Data owners and stewards |
| `UpstreamLineage` | Dataset-to-dataset lineage |
| `GlobalTags` | Tags for classification |
| `GlossaryTerms` | Business glossary term associations |
| `InstitutionalMemory` | Links to external documentation |

---

## References

- [DataHub Java SDK V1 Guide](https://datahubproject.io/docs/metadata-integration/java/as-a-library)
- [DataHub SDK V2 Guide](https://datahubproject.io/docs/metadata-integration/java/as-a-library-v2) (newer, type-safe API)
- [MetadataChangeProposal documentation](https://datahubproject.io/docs/advanced/mcp-mcl)
- [DataHub Quickstart](https://datahubproject.io/docs/quickstart)
- [Source repository](https://github.com/datahub-project/datahub)

---

## License

This project is provided as example code for educational purposes. The DataHub Java SDK (`io.acryl:datahub-client`) is licensed under the [Apache License 2.0](https://github.com/datahub-project/datahub/blob/master/LICENSE).
