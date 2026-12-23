// Part 2 of Question-Wise Data Engineer Interview Hub (v6 + Accenture JD)
// Topics 4-7: Data Modeling (5 Qs), AWS & v6 Projects (8 Qs), Kafka Basics (2 Qs), Behavioral & HR (5 Qs) = 20 Qs (Total 56 Qs)

window.PREP_MODULES_PART2 = [
  {
    id: "modeling",
    week: "Topic 4 · 5 Questions",
    title: "Data Modeling, Redshift Medallion & Warehousing Q&A",
    goal: "Explain your Redshift Medallion layers, Snowflake Schema, SCD Type 1/2, and incremental/idempotent loads like a senior DE.",
    tasks: [
      {
        id: "4.1",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q37. Explain the Medallion Architecture you built in Amazon Redshift (Staging -> Conformed -> Reporting).",
        spoken: "In our pharma analytics warehouse on Amazon Redshift, we organize data across three logical layers following Medallion Architecture. First is the Staging Layer (Bronze equivalent), which receives raw ingested data via Lambda COPY commands straight from our Refined S3 bucket—we keep schemas faithful to source for auditability. Second is the Conformed Layer (Silver equivalent), where stored procedures deduplicate records, apply business rules, enforce SCD Type 1 and Type 2 history, and validate referential integrity across 20+ tables. Third is the Reporting Layer (Gold equivalent), modeled as a Snowflake Schema with pre-joined business metrics and aggregated views built specifically so Tableau dashboards load fast.",
        intuition: [
          "<strong>3 Layers to recite smoothly:</strong> <strong>Staging</strong> (raw COPY landing) &rarr; <strong>Conformed</strong> (dedup + SCD Type 1/2 + business rules) &rarr; <strong>Reporting</strong> (Snowflake Schema powering Tableau).",
          "<strong>Why 3 layers:</strong> Isolates bad upstream source changes from crashing executive Tableau dashboards!"
        ],
        codeLang: "sql",
        code: `-- Staging -> Conformed -> Reporting inside Redshift schemas:
-- 1. COPY INTO stg_claims FROM 's3://refined/claims/' IAM_ROLE '...' FORMAT AS PARQUET;
-- 2. CALL sp_load_conformed_claims();   -- Dedup + SCD Type 2
-- 3. CALL sp_refresh_rpt_sales_star();  -- Snowflake Schema dims/facts for Tableau`,
        trap: "Follow-up: Why transform inside Redshift (ELT) for Project 1 instead of doing everything in Glue? For massive relational multi-table joins across 20+ warehouse tables, Redshift MPP SQL is super fast once Glue cleans nulls/types."
      },
      {
        id: "4.2",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q38. What is the difference between Star Schema and Snowflake Schema, and why did you use Snowflake Schema?",
        spoken: "In a Star Schema, a central Fact table connects directly to flat, denormalized Dimension tables—so queries need fewer joins and run super fast, though dimensions repeat redundant hierarchy attributes like region or category names. In a Snowflake Schema, large Dimension tables are normalized into sub-dimension hierarchies—for example Doctor splits into Clinic, Specialty, and Territory sub-dimensions. We used Snowflake Schema in our Redshift Reporting layer because pharma hierarchies—doctors, hospitals, brick territories, and therapeutic specialties—share complex many-to-many lookups across multiple fact tables, so normalizing sub-dimensions eliminated update anomalies and saved storage while DISTKEY/SORTKEY kept Tableau queries fast.",
        intuition: [
          "<strong>Star Schema:</strong> Denormalized dims, fewer joins, faster simple reads, minor data redundancy.",
          "<strong>Snowflake Schema:</strong> Normalized sub-dimensions, saves space, avoids duplicate hierarchy updates across shared pharma dims."
        ],
        codeLang: "",
        code: "",
        trap: "Rule: In reporting BI tools like Tableau, too many snowflake hops can slow reads if DISTKEY isn't aligned—mention you aligned Redshift keys + pre-aggregated reporting views!"
      },
      {
        id: "4.3",
        round: "r1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q39. What is SCD Type 1 vs SCD Type 2? How do you implement SCD Type 2 in SQL / Redshift?",
        spoken: "Slowly Changing Dimensions track how dimension attributes change over time. SCD Type 1 simply overwrites the old value with the latest value—for example fixing a spelling mistake in a doctor's name where history doesn't matter. SCD Type 2 preserves full historical accuracy by inserting a brand-new row with a new surrogate key, setting the old row's is_current flag to false and end_date to today, and opening the new row with is_current = true and end_date = '9999-12-31'. We need SCD Type 2 whenever historical reporting depends on what territory a sales rep or doctor belonged to last quarter rather than today.",
        intuition: [
          "<strong>Type 1:</strong> Overwrite (no history). <strong>Type 2:</strong> Expire old row (<code>is_current=false, end_dt=today</code>) + Insert new row (<code>is_current=true, end_dt='9999-12-31'</code>).",
          "<strong>Detecting real changes fast:</strong> Compare an <code>MD5</code>/<code>SHA2</code> hash of tracked columns instead of writing 15 <code>OR a != b</code> checks!"
        ],
        codeLang: "sql",
        code: `-- 2-Step Atomic SCD Type 2 in Redshift (inside BEGIN ... COMMIT):
BEGIN TRANSACTION;

-- Step 1: Expire active rows whose attributes changed
UPDATE dim_doctor d
SET end_date = CURRENT_DATE - 1, is_current = FALSE
FROM stg_doctor s
WHERE d.doctor_id = s.doctor_id
  AND d.is_current = TRUE
  AND d.row_hash <> s.row_hash;

-- Step 2: Insert brand-new & updated versions
INSERT INTO dim_doctor (doctor_id, territory, row_hash, start_date, end_date, is_current)
SELECT s.doctor_id, s.territory, s.row_hash, CURRENT_DATE, '9999-12-31', TRUE
FROM stg_doctor s
LEFT JOIN dim_doctor d ON s.doctor_id = d.doctor_id AND d.is_current = TRUE
WHERE d.doctor_id IS NULL OR d.row_hash <> s.row_hash;

COMMIT;`,
        trap: "Wrap UPDATE + INSERT inside BEGIN ... COMMIT so Tableau never reads a doctor with zero active rows mid-refresh!"
      },
      {
        id: "4.4",
        round: "r1",
        tags: [],
        mins: "4 min",
        title: "Q40. What is a Fact vs Dimension table, and what are the 3 types of Fact tables?",
        spoken: "A Fact table stores measurable business events or numbers—like sales calls, claim amounts, or call duration—along with foreign keys pointing to Dimensions, and grows rapidly every day. A Dimension table stores descriptive business context—who, what, where, and when—such as Doctor, Product, Territory, and Calendar Date. There are three Fact types: Transactional facts (one row per event, e.g., every doctor visit), Periodic Snapshot facts (summary at fixed intervals, e.g., monthly sales metrics), and Accumulating Snapshot facts (tracks lifecycle milestones like order placed -> shipped -> delivered updated as stages complete).",
        intuition: [
          "<strong>Fact = Verbs / Numbers (tall, billions of rows).</strong>",
          "<strong>Dimension = Nouns / Context (wide, fewer rows, descriptive).</strong>"
        ],
        codeLang: "",
        code: "",
        trap: "What is a Factless Fact Table? A table recording events with no numeric measure (e.g., recording which doctors attended an event—only foreign keys!)."
      },
      {
        id: "4.5",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q41. Full Load vs Incremental Load (Watermark) — how do you make a pipeline idempotent on re-runs?",
        spoken: "Full load truncates and reloads the entire dataset each run, which only works for tiny dimension tables under a few MB. For large 100GB+ datasets, we use Incremental Load tracked via a high-watermark column like updated_at—pulling only changed records since the last successful run. To keep the pipeline strictly idempotent so re-running a failed batch never creates duplicate rows, I either overwrite only the target date partition dynamically, or load into staging and run an atomic DELETE + INSERT (or MERGE) keyed on business primary IDs before advancing the watermark.",
        intuition: [
          "<strong>Definition of Idempotency:</strong> Running the same pipeline 1 time or 5 times for the same date produces the <strong>exact same table state with 0 duplicates</strong>!",
          "<strong>Real safeguard:</strong> Look back 1–2 days (sliding watermark window) before merging to catch late-arriving records safely."
        ],
        codeLang: "sql",
        code: `-- Idempotent Redshift Partition/Batch Swap:
BEGIN;
DELETE FROM fact_calls WHERE call_date >= '2026-12-20';
INSERT INTO fact_calls SELECT * FROM stg_calls WHERE call_date >= '2026-12-20';
COMMIT;`,
        trap: "What happens if an upstream API delivers Tuesday's delayed file on Thursday? Your watermark sliding lookback or partition-based upsert catches it automatically!"
      }
    ]
  },
  {
    id: "aws",
    week: "Topic 5 · 8 Questions",
    title: "AWS Stack, Amazon Athena & Resume v6 Projects Q&A",
    goal: "Walk through Projects 1 & 2, OSRM on ECS, Athena S3 cost tuning, Lambda vs Glue, and CloudWatch/IAM cleanly.",
    tasks: [
      {
        id: "5.1",
        round: "r1",
        tags: ["v6"],
        mins: "6 min",
        title: "Q42. Walk me through Project 1 end-to-end: Multi-source S3 -> Email Alert -> Glue -> Refined S3 -> Lambda COPY -> Redshift -> Tableau.",
        spoken: "In Project 1, multiple upstream vendor and pharma source systems drop raw CSV and JSON feeds into our Amazon S3 Raw bucket. As soon as a new file lands, an S3 Event Notification triggers an operational status email alert and kicks off an AWS Glue ETL job. Inside Glue, using PySpark and explicit schemas, we standardize date/string formats, handle NULL values, quarantine malformed records, and write partitioned Parquet files into our Refined S3 bucket. That refined write triggers an AWS Lambda function that executes an Amazon Redshift COPY command from S3 into our Redshift Staging layer using IAM role auth—never slow row-by-row inserts. From there, Redshift stored procedures transform data through Staging, Conformed, and a Snowflake Schema Reporting layer powering Tableau.",
        intuition: [
          "<strong>Trace the exact chain smoothly:</strong> Raw S3 &rarr; S3 Event (Email + Glue trigger) &rarr; Glue clean &amp; Null handling &rarr; Refined S3 (Parquet) &rarr; Lambda triggers Redshift <code>COPY</code> &rarr; Medallion (Staging/Conformed/Reporting) &rarr; Tableau.",
          "<strong>Why COPY via Lambda instead of JDBC insert:</strong> Redshift <code>COPY</code> reads S3 files in parallel across all slices, orders of magnitude faster than row inserts!"
        ],
        codeLang: "sql",
        code: `-- Executed by AWS Lambda inside Redshift:
COPY stg.pharma_claims
FROM 's3://company-refined/claims/dt=2026-12-24/'
IAM_ROLE 'arn:aws:iam::123456789012:role/RedshiftS3ReadRole'
FORMAT AS PARQUET;`,
        trap: "Follow-up: Why not run Lambda directly on 50 GB raw files instead of Glue? Lambda caps at 15 min runtime and 10 GB RAM—Glue handles distributed multi-GB cleaning."
      },
      {
        id: "5.2",
        round: "r1",
        tags: ["v6"],
        mins: "6 min",
        title: "Q43. Walk me through Project 2: Sales Rep Route Optimization (EventBridge -> Viva + Redshift -> OSRM on ECS -> Greedy/TSP -> Salesforce).",
        spoken: "My second core project is an automated Sales Rep Route Optimization engine for pharma field reps visiting doctors and hospitals. We run two schedules via Amazon EventBridge: a monthly full optimization pipeline and a daily incremental re-optimization pipeline whenever reps update call requests or availability. On trigger, Lambda and AWS Glue PySpark extract dynamic targeting, doctor call opportunities, emails, hospital locations, and Territory Manager home addresses from Amazon Redshift and partner Viva feeds. We geocode addresses with AWS Location Service and compute real road distance/travel-time matrices using an OSRM routing engine deployed on Amazon ECS. Those refined matrices feed our Python optimization model using Greedy nearest-neighbor heuristics with constraint checks to build daily visit schedules pushed straight back into the Territory Manager module inside Salesforce.",
        intuition: [
          "<strong>3 Key Inputs:</strong> Doctor priority/opportunity scores + Doctor/Hospital addresses + Territory Manager (Rep) home address.",
          "<strong>Why Monthly + Daily pipelines:</strong> Monthly resets full territory plans; Daily EventBridge re-optimizes mid-month rep updates quickly.",
          "<strong>Algorithm answer:</strong> Mention <strong>Greedy Nearest-Neighbor + Priority Weighting + Daily Shift Constraints</strong> (realistic, fast in seconds per territory!)."
        ],
        codeLang: "text",
        code: `EventBridge (Monthly / Daily Schedule)
  -> Extract Redshift + Viva DT / Opportunity Data (Lambda & SQL)
  -> Geocode Lat/Long (AWS Location Service)
  -> Road Distance & Time Matrix (OSRM Docker on Amazon ECS)
  -> Glue PySpark Staging & Refined Matrix
  -> Route Optimization Model (Greedy + Priority Constraints)
  -> Push Final Visit Schedules -> Salesforce (Territory Manager UI)`,
        trap: "Follow-up: Why route optimization instead of straight-line Haversine distance? Straight-line distance ignores highways, rivers, and real driving speed—OSRM calculates true road drive time!"
      },
      {
        id: "5.3",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q44. Why did you move road distance/time calculations from AWS Location Service to OSRM running on Amazon ECS?",
        spoken: "Initially we used AWS Location Service for both geocoding addresses to latitude/longitude and calculating travel matrices between doctors and hospitals. However, during monthly territory-wide re-optimization across thousands of doctor-pair combinations per rep, AWS Location Service's API rate limits and per-matrix request costs became a bottleneck. So we kept AWS Location Service strictly for one-time address geocoding and deployed the open-source OSRM (Open Source Routing Machine) engine containerized inside Amazon ECS Fargate with regional OpenStreetMap road graphs loaded in memory. Calling our internal ECS endpoint eliminated external API throttling, lowered compute costs drastically, and computed travel matrices in milliseconds.",
        intuition: [
          "<strong>Two clear business wins:</strong> Eliminated AWS Location Service API throttling limits + cut recurring per-call API billing!",
          "<strong>Tech clarity:</strong> OSRM runs in Docker on <strong>Amazon ECS</strong> inside our VPC for sub-10ms internal calls."
        ],
        codeLang: "",
        code: "",
        trap: "Follow-up: How did you update map roads in OSRM? Periodic rebuild/refresh of the OSM PBF graph container image on ECS."
      },
      {
        id: "5.4",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q45. How does AWS Glue work? Explain DPUs, Crawler/Catalog, DynamicFrame vs Spark DataFrame, and Bookmarks.",
        spoken: "AWS Glue is Amazon's serverless Spark ETL service where we pay per DPU—Data Processing Unit, where 1 standard G.1X worker gives 4 vCPUs and 16 GB RAM—without managing clusters. Glue Data Catalog acts as our central metadata hive holding S3 table schemas so Glue, Athena, and Redshift Spectrum query seamlessly. Inside Glue PySpark scripts, AWS provides DynamicFrame alongside standard Spark DataFrames: DynamicFrame handles messy schemaless JSON cleanly with ResolveChoice, whereas Spark DataFrame has Catalyst optimizations and richer APIs, so I convert DynamicFrame to DF cleanly via .toDF() for joins and tuning. Finally, Glue Job Bookmarks track already-processed S3 file timestamps so incremental runs avoid re-reading old files.",
        intuition: [
          "<strong>Glue G.1X DPU =</strong> 4 vCPU, 16 GB RAM (G.2X = 8 vCPU, 32 GB RAM for heavy shuffles).",
          "<strong>Bookmarks gotcha:</strong> Only track immutable S3 objects by prefix/modification timestamp — disable if reprocessing backdated folders!"
        ],
        codeLang: "python",
        code: `dyf = glueContext.create_dynamic_frame.from_catalog(
    database="pharma_raw", table_name="claims",
    transformation_ctx="claims_src" # Required for Job Bookmarks!
)
df = dyf.toDF() # Convert to native Spark DF for Catalyst optimization`,
        trap: "Follow-up: Why pass transformation_ctx when using Glue Bookmarks? Glue tracks bookmark state keyed strictly by each source's transformation_ctx string!"
      },
      {
        id: "5.5",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q46. What is Amazon Athena and how do you use it on S3 while minimizing query costs?",
        spoken: "Amazon Athena is a serverless interactive query engine built on Trino/Presto that lets us run standard ANSI SQL directly against raw or refined files stored in Amazon S3 without spinning up any database or loading data into Redshift first. Since Athena charges roughly $5 per terabyte of data scanned, cost optimization is critical. First, I convert raw CSVs to columnar Parquet or ORC with Snappy compression so Athena reads only queried columns instead of full rows. Second, I partition S3 folders by date or region and filter on partition keys in WHERE clauses so Athena skips 95% of unrelated folders. In our workflow, QA engineers and analysts use Athena directly on S3 Refined data for fast validation before Redshift reporting.",
        intuition: [
          "<strong>Athena Billing Formula:</strong> You pay strictly per <strong>TB scanned</strong> in S3!",
          "<strong>3 Cost Cutters:</strong> Columnar Parquet/ORC + S3 Partition Pruning + Avoid <code>SELECT *</code>."
        ],
        codeLang: "sql",
        code: `-- Costly: scans all dates and every column
SELECT * FROM raw_claims;

-- 95%+ cheaper in Athena: hits only Dec 2026 folder & reads 2 Parquet columns
SELECT doctor_id, SUM(amount)
FROM refined_claims
WHERE year = '2026' AND month = '12'
GROUP BY doctor_id;`,
        trap: "Follow-up: Did MSICK REPAIR TABLE add new S3 partitions in Athena? Yes—MSCK REPAIR TABLE table_name syncs Hive-style S3 partitions into Glue Data Catalog (or use Partition Projection!)."
      },
      {
        id: "5.6",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q47. AWS Lambda vs AWS Glue — when do you pick Lambda over Glue, and what are Lambda's hard limits?",
        spoken: "AWS Lambda is ideal for lightweight, event-driven orchestration and quick sub-second to few-minute API calls—for instance firing a Redshift COPY SQL trigger when a refined S3 object arrives, calling Salesforce REST endpoints, or validating small config files under a few hundred MB. Its hard limits are 15 minutes max execution time, 10 GB max memory, and 10 GB ephemeral /tmp disk. Whenever I need distributed multi-GB file cleaning, joins, schema enforcement, or Parquet compaction across hundreds of files, I always choose AWS Glue (PySpark), which scales horizontally across Spark workers with zero 15-minute ceiling.",
        intuition: [
          "<strong>Memorize Lambda Hard Limits:</strong> <strong>15 min</strong> timeout, <strong>10 GB</strong> RAM, <strong>250 MB</strong> unzipped deployment package (or 10 GB container image).",
          "<strong>Rule:</strong> Control/Trigger/Small API &rarr; Lambda. Multi-GB ETL/Joins &rarr; Glue."
        ],
        codeLang: "",
        code: "",
        trap: "Follow-up: How can Lambda call Redshift asynchronously without waiting for a 20-minute query? Use AWS Redshift Data API (ExecuteStatement returns query ID immediately!)."
      },
      {
        id: "5.7",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q48. How do you implement monitoring, logging, alerting, and data governance across AWS pipelines?",
        spoken: "We build observability at both infrastructure and data-quality layers. All Lambda, Glue, and ECS OSRM containers emit structured JSON logs (with run_id, batch_date, and row counts) directly to Amazon CloudWatch Logs. We configure CloudWatch Metric Filters and Alarms paired with EventBridge rules so any Glue failure, Lambda error spike, or SLA breach sends an immediate Amazon SNS alert to our team email/Slack, while failed Lambda events route to an SQS Dead Letter Queue for safe replay. For Data Governance, we enforce S3 server-side encryption (SSE-S3/KMS), IAM least-privilege roles without hardcoded keys, Glue Catalog column schemas, and quarantine buckets for schema-mismatch or null-key records.",
        intuition: [
          "<strong>4 Pillars (Matches Accenture JD!):</strong> <strong>CloudWatch</strong> structured logs + <strong>EventBridge/SNS</strong> alerts + <strong>SQS DLQ</strong> + <strong>IAM/KMS/Quarantine</strong> governance.",
          "<strong>Data Quality check examples:</strong> Row count reconciliation (source vs Redshift), primary-key NULL % threshold, schema drift quarantine."
        ],
        codeLang: "",
        code: "",
        trap: "Interview bonus: Always tag S3 buckets & Glue jobs with Environment/Project tags for AWS cost attribution!"
      },
      {
        id: "5.8",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q49. How do you debug an IAM Access Denied error in S3/Glue/Redshift, and how do you fix small Parquet files in S3?",
        spoken: "When an S3 or Redshift COPY job fails with IAM Access Denied, I check four things systematically: first, does the executing IAM Role (Glue or Redshift role, not my personal IAM user!) have both s3:ListBucket on the bucket ARN and s3:GetObject/PutObject on bucket/*; second, if the bucket uses SSE-KMS encryption, does the role also have kms:Decrypt permissions on that KMS key policy; third, check S3 Bucket Policies for explicit Deny statements or VPC endpoint conditions; and fourth verify AWS STS / CloudTrail AccessDenied logs. For the small-file problem on S3—millions of tiny 1 MB files making Athena and Spark slow—we schedule a Glue compaction job that reads small files and rewrites balanced 128–256 MB Parquet files using coalesce() or maxRecordsPerFile.",
        intuition: [
          "<strong>Access Denied 4-Check List:</strong> (1) Execution Role ARN &rarr; <code>ListBucket</code> (no <code>/*</code>) + <code>Get/PutObject</code> (with <code>/*</code>), (2) <strong>KMS Key Policy</strong> (`kms:Decrypt`), (3) S3 Bucket Policy explicit Deny, (4) CloudTrail.",
          "<strong>Target S3 Parquet file size:</strong> <strong>128 MB to 256 MB</strong> per file."
        ],
        codeLang: "",
        code: "",
        trap: "Common real bug: Granting s3:GetObject on arn:aws:s3:::my-bucket/* WITHOUT granting s3:ListBucket on arn:aws:s3:::my-bucket!"
      }
    ]
  },
  {
    id: "kafka",
    week: "Topic 6 · 2 Questions",
    title: "Apache Kafka (Basics Only — Accenture JD Aligned)",
    goal: "Answer Accenture's Good-to-Have Kafka basics clearly without overclaiming deep Spark-Streaming internals.",
    tasks: [
      {
        id: "6.1",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q50. Explain Apache Kafka basics: Broker, Topic, Partition, Offset, Producer, and Consumer Group.",
        spoken: "Apache Kafka is a distributed, fault-tolerant event streaming platform used to decouple data producers from downstream consumers at high throughput. Data is organized into named feeds called Topics—similar to logical folders—and each Topic is split into ordered, append-only logs called Partitions distributed across Kafka Broker servers for scalability. Every message inside a Partition gets a strictly increasing integer sequence ID called an Offset. Producers publish events to Topics—optionally passing a message Key so related events always route to the same Partition—while Consumers subscribe inside a Consumer Group, where Kafka ensures each Partition is read by at most one Consumer instance inside that group for parallel processing.",
        intuition: [
          "<strong>Key rule to state:</strong> 1 Partition &rarr; at most 1 Consumer inside a Consumer Group (so 4 partitions + 5 consumers leaves <strong>1 consumer idle</strong> — just like Spark cores/partitions!).",
          "<strong>Keep it honest:</strong> Frame Kafka cleanly as event streaming fundamentals you understand and can integrate with pipelines."
        ],
        codeLang: "text",
        code: `Topic ("rx_events", 3 Partitions across 3 Brokers):
  Partition 0: [offset 0] [offset 1] [offset 2]  --> Consumer A1 (Group 1)
  Partition 1: [offset 0] [offset 1]             --> Consumer A2 (Group 1)
  Partition 2: [offset 0] [offset 1] [offset 2]  --> Consumer A3 (Group 1)`,
        trap: "How can two different downstream apps (e.g., Audit + Analytics) both read every message? Put them in TWO different Consumer Groups!"
      },
      {
        id: "6.2",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q51. How does Kafka guarantee message ordering, durability, and handle Consumer lag?",
        spoken: "Kafka guarantees strict message ordering ONLY within a single Partition—never across an entire multi-partition Topic. So if order matters for a doctor_id or order_id, the Producer sends that ID as the partition Key so all events for that entity hash into the same Partition. Durability comes from Partition Replication across multiple Brokers (typically Replication Factor = 3 with one Leader and In-Sync Replicas/ISR) plus acks=all on the Producer, while messages stay persisted on disk for a retention window like 7 days regardless of consumption. If Consumer Lag grows—meaning messages arrive faster than consumers process them—we scale consumers up to the Partition count or tune batch size.",
        intuition: [
          "<strong>Ordering Rule:</strong> Ordering is guaranteed <strong>per Partition</strong> (via same Partition Key), NOT globally across partitions!",
          "<strong>Durability:</strong> Replication Factor &ge; 2/3 + In-Sync Replicas (ISR) + Producer <code>acks=all</code>."
        ],
        codeLang: "",
        code: "",
        trap: "Does Kafka delete a message immediately once a consumer reads it? No! Retention is time/size-based (default 7 days), allowing consumers to replay from an earlier offset."
      }
    ]
  },
  {
    id: "behavioral",
    week: "Topic 7 · 5 Questions",
    title: "Behavioral, STAR Stories, Hello App Store & HR Q&A",
    goal: "Your exact 90s Intro, Project Pitches, Leadership/Mentoring stories, and HR scripts from Resume v6.",
    tasks: [
      {
        id: "7.1",
        round: "r1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q52. Tell me about yourself and walk me through your 5+ years of Data Engineering experience.",
        spoken: "Sure! I am Lakhbeer Shah, a Data Engineer with 5+ years of hands-on experience designing scalable ETL/ELT pipelines, cloud data warehouses, and data modeling solutions primarily on AWS, Python, SQL, and PySpark. Currently at Indegene, I focus on pharma data engineering—most notably building an event-driven ingestion platform across S3, AWS Glue, Amazon Athena, Lambda, and Amazon Redshift Medallion layers powering Tableau, as well as a Sales Rep Route Optimization pipeline integrating Redshift, Viva feeds, OSRM on Amazon ECS, and Salesforce. Previously, I reduced complex SQL and PL-SQL query runtimes by 70% on 100GB+ datasets and migrated Product Metrics workflows from AWS Step Functions to Databricks Workflows. Now I am looking to join an enterprise consulting environment like Accenture where I can bring strong AWS, PySpark, Redshift, and end-to-end delivery ownership.",
        intuition: [
          "<strong>Memorize the 4 beats cleanly (~60-75s):</strong> (1) 5+ yrs DE on AWS/Python/SQL/Redshift/PySpark &rarr; (2) Project 1 + Project 2 at Indegene &rarr; (3) 70% SQL optimization + Databricks Workflows migration &rarr; (4) Why Accenture / enterprise cloud scale.",
          "<strong>Delivery Tip:</strong> Speak calmly like talking to a colleague, never rush."
        ],
        codeLang: "",
        code: "",
        trap: "Stay 100% faithful to your v6 resume dates and tools—emphasize Amazon Redshift, AWS Glue, EventBridge, and Databricks Workflows as your core production stack!"
      },
      {
        id: "7.2",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q53. Walk me through your personal open-source project: Hello App Store.",
        spoken: "Hello App Store is my open-source distribution platform built with Python, GitHub Actions, REST APIs, and a QR-code companion flow across 8 lightweight cross-platform Android TV, Tablet, and Mobile apps—stemming from my Clean My TV optimization work. I automated build verification using GitHub Actions and enforced SHA-256 checksum integrity on every APK release so users only install verified builds. I also built an internal zero-latency Wi-Fi TV remote pairing Phone and TV over local sockets for instant responsive control without traditional remote lag. Anyone can test it straight via the link or QR code on my resume.",
        intuition: [
          "<strong>Why interviewers love this side project:</strong> Shows genuine engineering passion outside work — Python automation, GitHub Actions CI/CD, SHA-256 integrity checks, and clean networking.",
          "<strong>Keywords to mention:</strong> 8 lightweight apps, GitHub Actions automated builds, SHA-256 checksums, zero-latency Wi-Fi TV remote."
        ],
        codeLang: "",
        code: "",
        trap: "Keep it crisp (30-45 seconds) so the interviewer sees software engineering craft while keeping focus on Data Engineering."
      },
      {
        id: "7.3",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q54. How have you mentored junior engineers, run PR reviews, and communicated with non-technical stakeholders?",
        spoken: "With 5+ years of experience, I actively review pull requests for junior team members across SQL, Glue PySpark, and Redshift transformations—specifically checking for sargable WHERE predicates, missing NULL/COALESCE handling, incremental idempotency, and avoiding collect() or SELECT *. For instance, I walked junior engineers through EXPLAIN plans on 100GB+ Redshift tables so they learned why DISTKEY alignment prevented cluster-wide shuffles. With non-technical pharma commercial stakeholders and sales managers, I translate technical jargon like latency or routing constraints into business outcomes—such as showing how daily OSRM schedule refreshes fit more priority doctor visits inside driving hours.",
        intuition: [
          "<strong>Matches Accenture JD directly:</strong> 'Able to coach junior team members' + 'Communicate solutions to non-technical stakeholders'.",
          "<strong>Mention concrete PR review checklist:</strong> Sargable dates, NULLs, Idempotency, <code>SELECT</code> explicit columns."
        ],
        codeLang: "",
        code: "",
        trap: "Don't just say 'I helped juniors'—always name 2 exact things you catch in their code reviews!"
      },
      {
        id: "7.4",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q55. Tell me about a tough production challenge or architecture decision using the STAR method.",
        spoken: "Situation: On our Product Metrics pipeline originally orchestrated via AWS Step Functions and Lambda, upstream source tables migrated into Databricks Lakehouse, and pulling multi-GB increments back across external APIs caused payload limits and frequent retries. Task: I needed to decide quickly how to deliver reliable metrics within SLA without building brittle glue code. Action: I evaluated pulling vs pushing compute, aligned with leads, and refactored the orchestration natively inside Databricks Workflows with modular notebook tasks, automated retries, and unified job logging—completely retiring the redundant cross-cloud polling step. Result: Failures dropped to near-zero, end-to-end SLA stayed on time, and debugging happened cleanly from one place.",
        intuition: [
          "<strong>Keep backup STAR ready:</strong> Story 1 (<strong>70% SQL optimization</strong>), Story 2 (<strong>Location Service &rarr; OSRM on ECS</strong>), or Story 3 (<strong>Step Functions &rarr; Databricks Workflows</strong>).",
          "<strong>Structure cleanly:</strong> S (1 line) &rarr; T (1 line) &rarr; A (3 clear engineering actions) &rarr; R (measurable outcome)."
        ],
        codeLang: "",
        code: "",
        trap: "If asked about a disagreement with a manager/teammate: keep it data-driven—explain you benchmarked cost/latency metrics cleanly rather than arguing opinions."
      },
      {
        id: "7.5",
        round: "r1",
        tags: ["v6"],
        mins: "3 min",
        title: "Q56. HR Quick Fire: Notice period, why switching after ~5 years, and PDM University degree verification?",
        spoken: "First, on switching: I have had a great 5+ year run owning end-to-end pharma pipelines, Redshift warehousing, and cloud optimization, and now I am eager for larger multi-client enterprise scale at a consulting leader like Accenture where I can work across diverse AWS and Databricks architectures. Second, my academic background is a full-time 16-year education track including B.Tech / graduation from PDM University, Delhi NCR, meeting full-time verification standards cleanly. Third, on notice period and location, I am transparent about my exact release timeline and flexible for hybrid collaboration.",
        intuition: [
          "<strong>Never badmouth your current employer</strong>—frame switching purely around scale, diverse enterprise clients, and growth.",
          "<strong>Matches Accenture BGV rule:</strong> Explicitly specifies '15+ years full-time education' (`PDM University, Delhi NCR | Full-Time`)."
        ],
        codeLang: "",
        code: "",
        trap: "If asked expected CTC: share market-aligned DE 5 YOE range politely after confirming total fixed + variable structure."
      }
    ]
  }
];

window.V6_STORIES = [
  {
    title: "Story 1: Flagship 70% SQL / PL-SQL Query Optimization (Summary & Experience)",
    meta: "100GB+ Datasets · 20+ Tables · PostgreSQL / PL-SQL · Amazon Redshift · Snowflake Schema",
    points: [
      "Problem: Legacy batch stored procedures on 100GB+ pharma datasets across 20+ tables ran slowly, threatening BI reporting SLAs.",
      "Action: Analyzed EXPLAIN plans; replaced row-by-row logic with set-based staging tables, converted non-sargable date functions into range predicates, aligned Redshift DISTKEY/SORTKEY, switched full truncates to incremental date merges, and scheduled ANALYZE/VACUUM.",
      "Result: Cut SQL query execution runtime by 70% with reliable SCD Type 1 & 2 history."
    ]
  },
  {
    title: "Story 2: Project 1 — Event-Driven AWS Lakehouse & Redshift Medallion",
    meta: "Amazon S3 · AWS Glue (PySpark) · Amazon Athena · AWS Lambda (COPY) · Amazon Redshift · Tableau",
    points: [
      "Flow: Multi-source ingestion to Raw S3 -> S3 Event triggers Email + Glue PySpark ETL -> Refined S3 Parquet + Athena ad-hoc validation -> Lambda COPY into Redshift.",
      "Modeling: 3-tier Medallion (Staging -> Conformed -> Reporting) modeled as Snowflake Schema across multiple Redshift stored procedures.",
      "Impact: Reliable automated cleaning, null/corrupt handling, and sub-second Tableau analytics."
    ]
  },
  {
    title: "Story 3: Project 2 — Sales Rep Route Optimization (AWS + OSRM on ECS + Salesforce)",
    meta: "EventBridge · Lambda · Glue PySpark · AWS Location Service · OSRM on ECS · Salesforce",
    points: [
      "Problem: Field reps needed daily and monthly optimized doctor/hospital schedules around Territory Manager addresses and priority scores.",
      "Action: Migrated high-volume road matrix lookups from AWS Location Service to self-hosted OSRM Docker on Amazon ECS to eliminate API rate limits; integrated Greedy routing model back into Salesforce.",
      "Impact: Monthly full + daily EventBridge re-optimization pipelines delivering dynamic schedules inside Salesforce."
    ]
  },
  {
    title: "Story 4: AWS Step Functions -> Databricks Workflows Migration (Product Metrics)",
    meta: "Databricks Workflows · PySpark Optimization · Broadcast Joins · Skew Handling",
    points: [
      "Problem: Product Metrics source tables moved into Databricks; pulling large payloads into AWS Step Functions hit API limits and operational fragmentation.",
      "Action: Migrated orchestration cleanly inside Databricks Workflows, co-locating compute, retries, CloudWatch/DBFS alerts, and PySpark optimizations.",
      "Impact: Eliminated cross-platform API limits with unified pipeline observability."
    ]
  },
  {
    title: "Story 5: Personal Open-Source Project — Hello App Store & Mentoring",
    meta: "Python · GitHub Actions CI/CD · REST API · SHA-256 · Zero-Latency Wi-Fi Remote · QR",
    points: [
      "Project: Open-source store spanning 8 lightweight apps (TV/Tablet/Mobile) built on Clean My TV experience, with GitHub Actions SHA-256 verification and zero-latency Wi-Fi remote.",
      "Leadership: Mentored junior engineers on PR reviews (sargable SQL, NULL safety, idempotency) and aligned technical designs with non-technical pharma stakeholders."
    ]
  }
];
