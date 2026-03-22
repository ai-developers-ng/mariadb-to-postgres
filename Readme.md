# MariaDB → PostgreSQL CDC Pipeline

Real-time Change Data Capture using AWS MSK (Kafka), Debezium MSK Connect, and Lambda.

## Architecture

```
MariaDB (binlog)
  └─► Debezium MSK Connect  ──►  MSK (Kafka, TLS)  ──►  Lambda  ──►  PostgreSQL
                                                              │
                                                              └─► SQS DLQ (on failure)
```

**What it does:**
- Debezium reads the MariaDB binary log and publishes change events to Kafka
- A RegexRouter SMT routes all 130+ table topics into a single Kafka topic
- Lambda consumes that topic, upserts inserts/updates, and deletes rows in PostgreSQL
- Source schema `TKR` is mapped to target schema `TKRREPL`; table names stay the same
- Both MariaDB and PostgreSQL credentials are stored in AWS Secrets Manager
- Failed partitions are sent to an SQS Dead Letter Queue with full error context
- CloudWatch alarms fire on Lambda errors or DLQ depth > 0

---

## Before You Deploy

### 1. Enable MariaDB binary logging

Add to `/etc/mysql/my.cnf` (or `my.ini`) and restart MariaDB:

```ini
log_bin          = mysql-bin
binlog_format    = ROW
binlog_row_image = FULL
server_id        = 1        # must be unique across all replicas
```

Create a dedicated replication user:

```sql
CREATE USER 'debezium'@'%' IDENTIFIED BY 'strong-password';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT
  ON *.* TO 'debezium'@'%';
FLUSH PRIVILEGES;
```

---

### 2. Run the initial load (required before CDC starts)

The initial load copies all existing rows from MariaDB `TKR` into PostgreSQL `TKRREPL`
before the CDC pipeline starts. This is far faster than Debezium's built-in snapshot
(`snapshot.mode: initial`), which routes every row through Kafka.

**Run this from an EC2 instance in the same VPC as both databases** — same-VPC
traffic avoids the public internet and gets you 1–10 Gbps throughput.

#### 2a. Set up the EC2 instance

```bash
# Amazon Linux 2 / Ubuntu
sudo yum install -y python3-pip   # or: sudo apt install -y python3-pip
pip3 install pymysql psycopg2-binary
```

#### 2b. Run with `--create-tables` (recommended)

The `--create-tables` flag translates the MariaDB schema to PostgreSQL DDL automatically.
You do **not** need to create the schema or tables manually beforehand.

```bash
python3 initial_load.py \
  --source-host mariadb.internal \
  --source-user debezium \
  --source-pass SECRET \
  --source-db   TKR \
  --target-host postgres.internal \
  --target-user pgwriter \
  --target-pass SECRET \
  --target-db   targetdb \
  --target-schema TKRREPL \
  --create-tables \
  --workers 4 \
  --batch-size 10000
```

#### 2c. If tables already exist in PostgreSQL

Omit `--create-tables`. The script will insert directly into the existing tables.

```bash
python3 initial_load.py \
  --source-host mariadb.internal --source-user debezium --source-pass SECRET \
  --source-db TKR \
  --target-host postgres.internal --target-user pgwriter --target-pass SECRET \
  --target-db targetdb --target-schema TKRREPL \
  --workers 4
```

#### 2d. CLI reference

| Flag | Default | Description |
|---|---|---|
| `--source-host` | required | MariaDB hostname |
| `--source-port` | `3306` | MariaDB port |
| `--source-user` | required | MariaDB user |
| `--source-pass` | required | MariaDB password |
| `--source-db` | required | MariaDB database/schema (e.g. `TKR`) |
| `--target-host` | required | PostgreSQL hostname |
| `--target-port` | `5432` | PostgreSQL port |
| `--target-user` | required | PostgreSQL user |
| `--target-pass` | required | PostgreSQL password |
| `--target-db` | required | PostgreSQL database name |
| `--target-schema` | `TKRREPL` | PostgreSQL schema to write into |
| `--create-tables` | off | Translate MariaDB schema → PostgreSQL DDL and create tables |
| `--workers` | `4` | Tables loaded in parallel (each worker has its own connections) |
| `--batch-size` | `10000` | Rows per INSERT batch |
| `--tables` | all | Comma-separated table filter, e.g. `ORDER_HEADER,ORDER_LINE` |
| `--no-truncate` | off | Skip TRUNCATE — safe for reruns, skips existing rows via ON CONFLICT DO NOTHING |
| `--log-level` | `INFO` | `DEBUG`, `INFO`, `WARNING`, or `ERROR` |

#### 2e. What `--create-tables` does and does not create

**Created automatically:**
- Target schema (`CREATE SCHEMA IF NOT EXISTS`)
- Tables with translated column types, NOT NULL constraints, basic DEFAULT values, and PRIMARY KEY

**NOT created** (add manually after the load for better performance):
- Secondary indexes — build on a populated table rather than maintaining during insert
- Foreign keys — load all tables first, then add FK constraints
- Triggers and sequences

#### 2f. MariaDB → PostgreSQL type mapping

| MariaDB type | PostgreSQL type | Notes |
|---|---|---|
| `TINYINT(1)` | `BOOLEAN` | MySQL/MariaDB convention |
| `TINYINT` | `SMALLINT` | |
| `SMALLINT` | `SMALLINT` | |
| `MEDIUMINT` | `INTEGER` | |
| `INT` / `INTEGER` | `INTEGER` | |
| `BIGINT` | `BIGINT` | |
| `UNSIGNED TINYINT` | `SMALLINT` | Promoted — PG has no unsigned types |
| `UNSIGNED SMALLINT` | `INTEGER` | Promoted |
| `UNSIGNED INT` | `BIGINT` | Promoted |
| `UNSIGNED BIGINT` | `NUMERIC(20)` | Promoted |
| `FLOAT` | `REAL` | |
| `DOUBLE` | `DOUBLE PRECISION` | |
| `DECIMAL(p,s)` | `NUMERIC(p,s)` | |
| `CHAR(n)` | `CHAR(n)` | |
| `VARCHAR(n)` | `VARCHAR(n)` | |
| `TINYTEXT` / `TEXT` / `MEDIUMTEXT` / `LONGTEXT` | `TEXT` | |
| `TINYBLOB` / `BLOB` / `MEDIUMBLOB` / `LONGBLOB` | `BYTEA` | |
| `BINARY` / `VARBINARY` | `BYTEA` | |
| `DATE` | `DATE` | |
| `TIME` | `TIME` | |
| `DATETIME` | `TIMESTAMP` | |
| `TIMESTAMP` | `TIMESTAMP` | |
| `YEAR` | `SMALLINT` | |
| `ENUM` / `SET` | `TEXT` | |
| `JSON` | `JSONB` | |
| `BIT(1)` | `BOOLEAN` | |
| `BIT(n)` | `BIT(n)` | |
| Spatial types | `TEXT` | Warning printed — consider PostGIS |
| `AUTO_INCREMENT` | `INTEGER` / `BIGINT` | Not SERIAL — explicit IDs insert cleanly |

#### 2g. Handling 100 GB+ datasets

The script is designed for large data volumes:

- **Streaming cursor** — `SSDictCursor` streams rows from MariaDB row by row; no full table is loaded into Python memory
- **Parallel workers** — `--workers 4` loads 4 tables simultaneously; increase if the DB server can handle it
- **Per-batch commits** — commits every `--batch-size` rows; a crash can be resumed with `--no-truncate`
- **Session timeouts** — sets `wait_timeout=28800` and `net_read_timeout=7200` on MariaDB to prevent connection drops during long table reads
- **Idempotent** — `ON CONFLICT DO NOTHING` means reruns are always safe

**Rerunning failed tables:**

```bash
# The summary prints a ready-made rerun command, e.g.:
python3 initial_load.py ... --tables ORDER_HEADER,AUDIT_LOG --no-truncate
```

#### 2h. Binlog handoff

At the end of the run the script prints the binlog coordinates captured when the
consistent snapshot was opened:

```
=================================================================
  BINLOG HANDOFF COORDINATES (captured at load start)
  binlog_file : mysql-bin.000042
  binlog_pos  : 1048576

  Deploy the CDC stack with SnapshotMode=schema_only.
  Debezium will stream changes from the current binlog
  position onward. Any DML that occurred during this load
  will arrive as CDC events and be upserted by Lambda.
=================================================================
```

Deploy the CDC stack immediately after the script finishes (Step 3 below). Any rows
changed in MariaDB during the load window will be corrected by CDC upserts.

---

### 3. Upload the Debezium plugin to S3

```bash
curl -LO https://repo1.maven.org/maven2/io/debezium/debezium-connector-mysql/2.5.0.Final/debezium-connector-mysql-2.5.0.Final-plugin.tar.gz

aws s3 mb s3://your-debezium-bucket
aws s3 cp debezium-connector-mysql-2.5.0.Final-plugin.tar.gz s3://your-debezium-bucket/
```

---

### 4. Build a psycopg2 Lambda Layer

Lambda does not include psycopg2. Build a layer once and supply its ARN as `Psycopg2LayerArn`:

```bash
mkdir -p python
pip install psycopg2-binary \
  --platform manylinux2014_x86_64 \
  --implementation cp \
  --python-version 3.11 \
  --only-binary=:all: \
  -t python/
zip -r psycopg2-layer.zip python/
aws lambda publish-layer-version \
  --layer-name psycopg2-python311 \
  --zip-file fileb://psycopg2-layer.zip \
  --compatible-runtimes python3.11
# Copy the LayerVersionArn from the output
```

---

## Deploy

```bash
aws cloudformation deploy \
  --template-file full-cdc-pipeline.yaml \
  --stack-name cdc-prod \
  --capabilities CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    VpcId=vpc-xxxxxxxx \
    SubnetIds="subnet-aaa,subnet-bbb" \
    SourceDBHost=mariadb.internal \
    SourceDBName=TKR \
    SourceDBPass=REPLACE_ME \
    PGHost=postgres.internal \
    PGDatabase=targetdb \
    PGUser=pgwriter \
    PGPass=REPLACE_ME \
    DebeziumBucket=your-debezium-bucket \
    DebeziumKey=debezium-connector-mysql-2.5.0.Final-plugin.tar.gz \
    Psycopg2LayerArn=arn:aws:lambda:us-east-1:123456789012:layer:psycopg2-python311:1 \
    SnapshotMode=schema_only
```

**Do not pass passwords on the command line in production.** Fetch them from SSM at deploy time:

```bash
aws cloudformation deploy \
  --template-file full-cdc-pipeline.yaml \
  --stack-name cdc-prod \
  --capabilities CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    VpcId=vpc-xxxxxxxx \
    SubnetIds="subnet-aaa,subnet-bbb" \
    SourceDBHost=mariadb.internal \
    SourceDBName=TKR \
    SourceDBPass=$(aws ssm get-parameter --name /cdc/source-db-pass --with-decryption --query Parameter.Value --output text) \
    PGHost=postgres.internal \
    PGDatabase=targetdb \
    PGUser=pgwriter \
    PGPass=$(aws ssm get-parameter --name /cdc/pg-pass --with-decryption --query Parameter.Value --output text) \
    DebeziumBucket=your-debezium-bucket \
    DebeziumKey=debezium-connector-mysql-2.5.0.Final-plugin.tar.gz \
    Psycopg2LayerArn=arn:aws:lambda:us-east-1:123456789012:layer:psycopg2-python311:1 \
    SnapshotMode=schema_only
```

---

## Parameters Reference

| Parameter | Default | Description |
|---|---|---|
| `VpcId` | — | VPC for MSK, Lambda, MSK Connect |
| `SubnetIds` | — | Comma-separated list of ≥2 subnets (different AZs) |
| `SourceDBHost` | — | MariaDB hostname |
| `SourceDBPort` | `3306` | MariaDB port |
| `SourceDBUser` | `debezium` | MariaDB replication user |
| `SourceDBPass` | — | MariaDB password (NoEcho — stored in Secrets Manager on deploy) |
| `SourceDBName` | — | MariaDB database to replicate (e.g. `TKR`) |
| `SourceDBServerId` | `184054` | Unique replication server ID — must differ from other replicas |
| `PGHost` | — | PostgreSQL hostname |
| `PGPort` | `5432` | PostgreSQL port |
| `PGUser` | — | PostgreSQL write user |
| `PGPass` | — | PostgreSQL password (NoEcho — stored in Secrets Manager, fetched by Lambda at runtime) |
| `PGDatabase` | — | Target PostgreSQL database name |
| `DebeziumBucket` | — | S3 bucket containing the Debezium connector plugin ZIP |
| `DebeziumKey` | — | S3 key for the Debezium connector plugin ZIP |
| `Psycopg2LayerArn` | — | Lambda Layer ARN for psycopg2 (Python 3.11) |
| `KafkaTopic` | `cdc.all-changes` | Kafka topic Lambda consumes |
| `SourceSchema` | `TKR` | MariaDB schema — events from other schemas are skipped |
| `TargetSchema` | `TKRREPL` | PostgreSQL schema to write into |
| `SnapshotMode` | `schema_only` | `schema_only` after `initial_load.py`; `initial` to let Debezium snapshot (slow for large datasets) |

---

## End-to-End Migration Sequence

Follow these steps in order for a clean, zero-data-loss migration.

**Step 1 — Run `initial_load.py` with `--create-tables`**

This creates the schema, creates all tables, and copies all existing rows:

```bash
python3 initial_load.py \
  --source-host mariadb.internal --source-user debezium --source-pass SECRET \
  --source-db TKR \
  --target-host postgres.internal --target-user pgwriter --target-pass SECRET \
  --target-db targetdb --target-schema TKRREPL \
  --create-tables --workers 4
```

Note the binlog coordinates printed at the end.

**Step 2 — Add secondary indexes and foreign keys in PostgreSQL** *(optional but recommended)*

```sql
-- Example: add indexes after data is loaded (much faster than during insert)
CREATE INDEX ON "TKRREPL"."ORDER_LINE" (order_id);
ALTER TABLE "TKRREPL"."ORDER_LINE"
  ADD CONSTRAINT fk_order FOREIGN KEY (order_id) REFERENCES "TKRREPL"."ORDER_HEADER"(id);
```

**Step 3 — Deploy the CDC stack with `SnapshotMode=schema_only`**

```bash
aws cloudformation deploy \
  --template-file full-cdc-pipeline.yaml \
  --stack-name cdc-prod \
  --capabilities CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    SnapshotMode=schema_only \
    ... (all other parameters)
```

Debezium starts streaming from the current binlog position. It does **not** re-read
existing rows. Any DML that occurred in MariaDB during the initial load will arrive
as CDC events and be upserted by Lambda (`ON CONFLICT DO UPDATE`).

**Step 4 — Verify**

```sql
-- MariaDB
SELECT COUNT(*) FROM TKR.ORDER_HEADER;

-- PostgreSQL (should match after CDC catches up)
SELECT COUNT(*) FROM "TKRREPL"."ORDER_HEADER";
```

Then make a test change in MariaDB and confirm it appears in PostgreSQL within seconds.

---

## What Was Built

| Resource | Purpose |
|---|---|
| `AWS::SecretsManager::Secret` (SourceDBSecret) | MariaDB credentials — injected into Debezium connector via CloudFormation Dynamic References |
| `AWS::SecretsManager::Secret` (PGSecret) | PostgreSQL credentials — fetched by Lambda at runtime, never in env vars |
| `AWS::EC2::SecurityGroup` | Self-referencing SG for MSK, Lambda, MSK Connect — ports 9092/9094 intra-group only |
| `AWS::MSK::Cluster` | Kafka cluster, TLS-only encryption, IAM + Unauthenticated auth |
| `AWS::KafkaConnect::CustomPlugin` | Debezium MySQL connector plugin loaded from S3 |
| `AWS::IAM::Role` (MSKConnectRole) | S3 + MSK + Secrets Manager access for Debezium — no wildcard actions |
| `AWS::KafkaConnect::Connector` | Debezium CDC connector with RegexRouter (all tables → single topic) |
| `AWS::SQS::Queue` | DLQ with SSE encryption and 14-day retention |
| `AWS::Logs::LogGroup` | Lambda log group with 30-day retention |
| `AWS::IAM::Role` (LambdaRole) | Scoped: Secrets Manager, SQS, MSK data plane, CloudWatch, VPC networking |
| `AWS::Lambda::Function` | CDC consumer — SQL injection safe, connection health checks, structured JSON logs |
| `AWS::Lambda::EventSourceMapping` | Wires Lambda to MSK topic — no manual console step needed |
| `AWS::CloudWatch::Alarm` ×2 | Lambda error alarm and DLQ depth alarm |

---

## Operational Runbook

### Checking replication health

```bash
# Lambda invocation errors (last hour)
aws cloudwatch get-metric-statistics \
  --namespace AWS/Lambda \
  --metric-name Errors \
  --dimensions Name=FunctionName,Value=cdc-lambda-cdc-prod \
  --start-time $(date -u -v-1H +%Y-%m-%dT%H:%M:%SZ) \
  --end-time $(date -u +%Y-%m-%dT%H:%M:%SZ) \
  --period 300 --statistics Sum

# DLQ message count
aws sqs get-queue-attributes \
  --queue-url $(aws cloudformation describe-stacks --stack-name cdc-prod \
    --query "Stacks[0].Outputs[?OutputKey=='DLQUrl'].OutputValue" --output text) \
  --attribute-names ApproximateNumberOfMessages
```

### Replaying DLQ messages

DLQ messages contain `partition`, `error_type`, `record_count`, `function_name`, and
`aws_request_id`. Inspect before replaying:

```bash
aws sqs receive-message --queue-url <DLQ_URL> --max-number-of-messages 1
```

Fix the root cause (e.g. missing table, type mismatch), then fix the data manually
or re-trigger the event.

### Adding a new table

1. Create the table in PostgreSQL:
   ```sql
   CREATE TABLE "TKRREPL"."new_table" (
     id INTEGER PRIMARY KEY,
     ...
   );
   ```
2. Run `initial_load.py` for that table to pre-populate existing rows:
   ```bash
   python3 initial_load.py ... --tables new_table --no-truncate
   ```
3. Debezium detects the new table automatically — no connector restart needed.
4. The Lambda PK cache (TTL 5 min) discovers the new table's primary key on first CDC event.

### Rotating PostgreSQL credentials

```bash
# 1. Update the secret
aws secretsmanager update-secret \
  --secret-id /cdc/cdc-prod/pg-credentials \
  --secret-string '{"host":"...","port":5432,"dbname":"...","username":"...","password":"NEW_PASS"}'

# 2. Lambda picks up the new credentials automatically on the next cold start
#    or within the Secrets Manager cache TTL (5 min). Force a cold start by
#    updating any environment variable:
aws lambda update-function-configuration \
  --function-name cdc-lambda-cdc-prod \
  --environment "Variables={PG_SECRET_ARN=$(aws secretsmanager describe-secret \
    --secret-id /cdc/cdc-prod/pg-credentials --query ARN --output text),\
DLQ_URL=...,SOURCE_SCHEMA=TKR,TARGET_SCHEMA=TKRREPL}"
```

### Rotating MariaDB credentials

```bash
# 1. Update the secret
aws secretsmanager update-secret \
  --secret-id /cdc/cdc-prod/source-db \
  --secret-string '{"host":"...","port":3306,"username":"debezium","password":"NEW_PASS","dbname":"TKR"}'

# 2. The Debezium connector was configured with the old password at deploy time.
#    Redeploy the connector to pick up the new secret value:
aws cloudformation deploy \
  --template-file full-cdc-pipeline.yaml \
  --stack-name cdc-prod \
  --capabilities CAPABILITY_NAMED_IAM \
  --parameter-overrides SourceDBPass=NEW_PASS ... (all other parameters)
```

---

## Known Limitations

1. **MariaDB credentials resolved at deploy time** — Both MariaDB and PostgreSQL
   credentials are stored in AWS Secrets Manager. PostgreSQL credentials are fetched
   by Lambda at runtime (fully secure). MariaDB credentials are resolved by
   CloudFormation at deploy time via Dynamic References and stored in the MSK Connect
   connector configuration. A principal with `kafkaconnect:DescribeConnector` may be
   able to read the resolved values. For true runtime resolution, bundle
   [`amazon-msk-config-providers`](https://github.com/aws-samples/msk-config-providers)
   with the Debezium plugin ZIP.

2. **Single Kafka topic** — All 130+ tables are routed to one topic via RegexRouter.
   Table identity is preserved in each event's `source.table` field. Lambda
   EventSourceMapping subscribes to this single topic.

3. **Schema evolution** — Adding or dropping columns in MariaDB requires the
   corresponding change in PostgreSQL before CDC events arrive. Column renames will
   cause Lambda errors until the PK cache TTL expires (5 min) and the new schema
   is used.

4. **No distributed transactions** — Each Kafka partition is committed independently.
   A Lambda crash mid-batch may cause partial writes. Kafka's at-least-once semantics
   combined with idempotent upserts (`ON CONFLICT DO UPDATE`) keep data consistent.

5. **AUTO_INCREMENT sequences** — `--create-tables` creates `AUTO_INCREMENT` columns
   as `INTEGER`/`BIGINT` (not `SERIAL`) so that explicit IDs load without conflict.
   If new rows need auto-generated IDs after the load, add a sequence manually:
   ```sql
   CREATE SEQUENCE "TKRREPL"."order_header_id_seq";
   ALTER TABLE "TKRREPL"."ORDER_HEADER"
     ALTER COLUMN id SET DEFAULT nextval('"TKRREPL"."order_header_id_seq"');
   SELECT setval('"TKRREPL"."order_header_id_seq"', MAX(id)) FROM "TKRREPL"."ORDER_HEADER";
   ```

6. **MSK broker sizing** — MSK is provisioned with `kafka.m5.large` (2 brokers, 100 GB
   EBS each). Review cost and resize based on actual throughput requirements.
