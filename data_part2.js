// Modules 4 - 8 + v6 Resume Stories Cheat Sheet
// 100% aligned strictly to Resume v6 & Accenture ATCI-5785027

window.PREP_MODULES_PART2 = [
  {
    id: "m4",
    week: "Week 4 · Module 4",
    title: "AWS v6 Stack, Amazon Athena & Project 1 + 2 Deep Dives",
    goal: "Speak confidently through every AWS service on v6 (S3, Glue, Athena, Lambda, EventBridge, Redshift, Location Service, internal ECS OSRM, IAM, CloudWatch) and both enterprise projects.",
    tasks: [
      {
        id: "4.1",
        round: "r1",
        tags: [],
        mins: "20 min",
        title: "4.1 Amazon S3 (Partitioning, Parquet, Lifecycle) & Amazon Athena (Querying S3)",
        spoken: "We store raw and refined layers on Amazon S3 using Hive-style date partitions like /year=YYYY/month=MM/day=DD/ and columnar Parquet format for compression and predicate pushdown. On top of S3 Refined Parquet files, we use Amazon Athena—serverless pay-per-TB-scanned SQL—for quick ad-hoc data validation and troubleshooting without spinning up Redshift compute.",
        intuition: [
          "<strong>Why Athena is on your <code>v6</code> resume:</strong> In Project 1, once AWS Glue writes cleaned <strong>Parquet</strong> files to <code>S3 Refined</code>, engineers/analysts run quick SQL checks directly on S3 via <strong>Athena</strong> (integrated with Glue Data Catalog).",
          "<strong>How Athena stays fast & cheap:</strong> Partition pruning (<code>WHERE year='2026' AND month='12'</code>) + Columnar Parquet (scans only selected columns instead of entire CSV rows—cuts scan size by 70–90%!)."
        ],
        codeLang: "Athena SQL",
        code: `-- External table pointing to S3 Refined Parquet (registered in Glue Data Catalog)
SELECT territory_id, COUNT(*) AS rows_loaded
FROM pharma_refined_db.sales_calls_parquet
WHERE year = '2026' AND month = '12'   -- Partition pruning saves Athena scan cost!
GROUP BY territory_id;`,
        trap: "Interviewer Trap: 'Athena vs Redshift—when do you use which?' Answer: Athena is serverless ad-hoc SQL directly on S3 for infrequent/validation queries; Redshift is a dedicated MPP data warehouse for sub-second concurrent Tableau dashboards and complex stored procedures."
      },
      {
        id: "4.2",
        round: "r1",
        tags: [],
        mins: "20 min",
        title: "4.2 AWS Glue (DPUs, DynamicFrame vs Spark DF, Catalog, Bookmarks) & Lambda Limits",
        spoken: "AWS Glue is our serverless Spark ETL engine billed by DPUs (1 G.1X worker = 4 vCPUs, 16 GB RAM). While DynamicFrame handles messy JSON schemas cleanly, I convert to Spark DataFrame via .toDF() for heavy PySpark joins, window functions, and partitioning optimizations. AWS Lambda has a strict 15-minute timeout and 10 GB memory limit, so I use Lambda strictly for lightweight triggers, API calls, and Redshift COPY orchestration—never heavy multi-GB ETL.",
        intuition: [
          "<strong>Glue Bookmarks vs Watermark:</strong> Glue Job Bookmarks auto-track which S3 files were already processed (great for append-only drops). If late-arriving updates overwrite keys, use an explicit timestamp/date watermark + idempotent merge.",
          "<strong>When NOT to use Lambda:</strong> Anything running >15 mins or processing >1–2 GB in memory belongs in AWS Glue or Databricks, never Lambda."
        ],
        codeLang: "PySpark (Glue)",
        code: `# Typical Glue job structure: DynamicFrame -> Spark DF -> Partitioned Parquet
dyf = glueContext.create_dynamic_frame.from_catalog(
    database="pharma_raw_db", table_name="sales_raw"
)
df = dyf.toDF()  # Convert to Spark DataFrame for full Catalyst & PySpark optimization
df_clean = df.dropna(subset=["doctor_id", "call_date"])
df_clean.write.mode("overwrite").partitionBy("call_date").parquet("s3://pharma-refined/calls/")`,
        trap: "Interviewer Trap: 'Difference between G.1X and G.2X workers in AWS Glue?' Answer: G.1X gives 1 DPU (4 vCPU, 16 GB RAM); G.2X gives 2 DPUs (8 vCPU, 32 GB RAM) used when wide shuffles or joins hit memory pressure."
      },
      {
        id: "4.3",
        round: "r2",
        tags: ["v6"],
        mins: "20 min",
        title: "4.3 Deep Dive — v6 Project 1: Event-Driven S3 -> Glue -> Athena -> Lambda COPY -> Redshift",
        spoken: "In Project 1 (2021–2025), multi-source files land in our S3 Raw bucket, automatically triggering email notifications and AWS Glue jobs for schema cleaning, null handling, and partitioned Parquet conversion into S3 Refined. That enables ad-hoc SQL checks in Amazon Athena while triggering an AWS Lambda function that runs a parallel Redshift COPY command into our Staging, Conformed, and Reporting Snowflake Schema layers for Tableau—cutting query times 70% and cloud costs up to 20%.",
        intuition: [
          "<strong>Walk through the 5 exact hops cleanly:</strong>",
          "1. <strong>S3 Raw Arrival:</strong> Triggers automated email alert + AWS Glue ETL job.",
          "2. <strong>Glue Cleaning:</strong> Handles nulls, standardizes columns, writes partitioned <strong>Parquet</strong> to <code>S3 Refined</code>.",
          "3. <strong>Athena Validation:</strong> Analysts/engineers can immediately query <code>S3 Refined</code> Parquet via Athena.",
          "4. <strong>Lambda Trigger -> Redshift COPY:</strong> S3 Refined arrival fires Lambda, which triggers Redshift <code>COPY</code> (loads Parquet slices in parallel across compute nodes—way faster than row-by-row INSERTs!).",
          "5. <strong>Redshift Medallion + Tableau:</strong> Stored procedures run SCD Type 1 & 2 updates across <code>Staging -> Conformed -> Reporting</code> (Snowflake Schema) for Tableau."
        ],
        codeLang: "Redshift COPY",
        code: `-- Executed via IAM Role (never hardcoded AWS keys!)
COPY staging.stg_sales_calls
FROM 's3://pharma-refined/calls/year=2026/month=12/'
IAM_ROLE 'arn:aws:iam::123456789012:role/RedshiftS3ReadRole'
FORMAT AS PARQUET;`,
        trap: "Interviewer Trap: 'How did you reduce AWS costs by up to 20%?' Answer: (1) Right-sizing Glue DPUs & enabling Auto Scaling instead of over-provisioned static clusters, (2) Writing compressed Parquet instead of raw CSV, (3) Cutting Redshift query runtime by 70% to avoid scaling up nodes."
      },
      {
        id: "4.4",
        round: "r2",
        tags: ["v6"],
        mins: "25 min",
        title: "4.4 Deep Dive — v6 Project 2: Sales Rep Route Optimization (EventBridge + OSRM + Glue + Salesforce)",
        spoken: "In my current Route Optimization project (2025–Present), Amazon EventBridge triggers both monthly full refreshes and incremental hourly re-optimization runs. Lambda and SQL pull Dynamic Targeting, Opportunity, email/call history, addresses, and Veeva feeds from Redshift. We geocode doctor, hospital, and rep addresses via Amazon Location Service, call an internal ECS-hosted OSRM routing service to get drive-time matrices without hitting paid API rate limits, tune Glue PySpark jobs to prep Staging-to-Refined inputs for an upstream greedy model, and sync final visit schedules to Salesforce Territory Manager.",
        intuition: [
          "<strong>Notice the safe, honest boundaries on <code>v6</code>:</strong>",
          "• <strong>Did you manage the ECS cluster?</strong> Say clearly: 'Another internal service hosted OSRM on ECS; I owned integrating our pipeline off paid Location Service distance APIs to consume the ECS OSRM endpoint.'",
          "• <strong>Did you invent the optimization math?</strong> Say clearly: 'Our pipeline processed and refined all inputs (DT, Opportunity, Veeva, OSRM travel times) in AWS Glue PySpark feeding the upstream greedy optimization model, and synced schedules back into Salesforce Territory Manager.'",
          "• <strong>Why BOTH monthly + hourly triggers?</strong> Monthly handles full territory realignment; incremental/hourly picks up rep schedule overrides or cancellations quickly."
        ],
        codeLang: "Pipeline Flow",
        code: `EventBridge (Monthly Cron + Hourly Incremental)
   └─> Lambda + SQL (extract DT, Opportunity, Email/Call, Address, Veeva from Redshift)
         └─> Amazon Location Service (Geocode addresses -> lat/long)
               └─> Internal ECS OSRM Service (Drive-time matrix -> saves API limits/cost!)
                     └─> AWS Glue PySpark (Partitioning/Caching/Broadcast -> Staging->Refined)
                           └─> Upstream Greedy Model -> Salesforce Territory Manager Schedules`,
        trap: "Interviewer Trap: 'Why switch distance calculation from AWS Location Service to OSRM while keeping Location Service for geocoding?' Answer: Geocoding happens once per unique new address (low API volume), whereas N x M distance matrices between reps and hundreds of doctors explode API calls and cost—self-hosted OSRM removes those API rate limits."
      },
      {
        id: "4.5",
        round: "r2",
        tags: [],
        mins: "15 min",
        title: "4.5 IAM Access Denied Debugging & Small Parquet File Compaction",
        spoken: "When an AWS pipeline fails with Access Denied, I check CloudWatch logs for the exact IAM role and denied action, then verify three layers: the IAM Role policy, the S3 Bucket policy, and any KMS key policy if the bucket uses SSE-KMS. For thousands of tiny Parquet files slowing down Glue/Athena, I run a scheduled PySpark compaction job using coalesce or AQE to write ~128MB–256MB Parquet files.",
        intuition: [
          "<strong>Tiny Files Problem:</strong> 10,000 tiny 100KB Parquet files create huge S3 LIST overhead and 10,000 Spark tasks. Compacting them into ~128MB–256MB files restores fast columnar speed."
        ],
        codeLang: "Debug Steps",
        code: `# Access Denied 3-Step Checklist:
1. Check CloudWatch Logs -> find exact failing Role + Action (e.g., s3:GetObject or kms:Decrypt)
2. Check IAM Role Policy -> ensure least-privilege permission exists
3. Check S3 Bucket Policy + KMS Key Policy -> cross-service/encrypted reads often fail on missing kms:Decrypt!`,
        trap: "Interviewer Trap: 'Never fix Access Denied by attaching AdministratorAccess in prod—always add only the specific least-privilege S3/KMS/Redshift action needed.'"
      }
    ]
  },
  {
    id: "m5",
    week: "Week 5 · Module 5",
    title: "PySpark Optimization, Databricks & Step Functions Migration",
    goal: "Master PySpark internals, tuning (Partitioning, Caching, Broadcast Joins), live PySpark DataFrame coding, Delta Lake basics, and your Step Functions -> Databricks story.",
    tasks: [
      {
        id: "5.1",
        round: "r1",
        tags: [],
        mins: "20 min",
        title: "5.1 Spark Architecture (Driver, Executor, DAG), Lazy Eval & Narrow vs Wide Transforms",
        spoken: "Apache Spark uses a Driver (creates the SparkSession and builds the logical/physical DAG) and distributed Worker Executors (which process data partitions in parallel). Transformations like filter() and select() are lazy—Spark optimizes the whole plan until an Action like write() or count() triggers execution. Narrow transforms like filter() stay within one partition, whereas Wide transforms like groupBy() or join() trigger an expensive network Shuffle.",
        intuition: [
          "<strong>Hierarchy to memorize:</strong> <code>Application -> Job (per Action) -> Stage (cut at every Shuffle) -> Task (1 partition on 1 CPU core)</code>.",
          "<strong>RDD vs DataFrame:</strong> Always use DataFrames—DataFrames have schema so Spark's Catalyst Optimizer and Tungsten binary engine run ~10x faster than raw Python RDDs."
        ],
        codeLang: "Concept Map",
        code: `Narrow (Fast, No Shuffle):  filter(), select(), withColumn(), map()
Wide   (Slow, Shuffle):     groupBy(), join(), distinct(), repartition(), Window.partitionBy()`,
        trap: "Interviewer Trap: 'Why does Spark wait until an Action to run?' Because Lazy Evaluation lets Catalyst push filters down to Parquet/S3 and prune unused columns BEFORE reading any bytes from disk."
      },
      {
        id: "5.2",
        round: "r1",
        tags: ["v6"],
        mins: "20 min",
        title: "5.2 PySpark Optimization: Partitioning (repartition vs coalesce), Caching & Broadcast Joins",
        spoken: "To tune PySpark jobs, I use repartition(N) when increasing partitions or balancing skewed data via full shuffle, and coalesce(N) when reducing partitions before writing to avoid an extra shuffle. For joining a large fact table with a small dimension table (<10MB default / tunable up to ~100MB), I use F.broadcast() to eliminate shuffling the huge fact table. And I only call cache() when a DataFrame is reused multiple times, unpersisting it afterward.",
        intuition: [
          "<strong>This bullet is literally in your <code>v6</code> Skills & Project 2!</strong> Expect direct questions on all three:",
          "• <strong><code>repartition(N)</code> vs <code>coalesce(N)</code>:</strong> <code>repartition</code> = full shuffle (increases OR decreases cleanly); <code>coalesce</code> = decrease only, no shuffle (fast before final write, but don't call <code>coalesce(2)</code> right before heavy processing or you'll run on only 2 cores!).",
          "• <strong>Broadcast Join:</strong> Sends a copy of the small DataFrame to every executor -> local join on huge DataFrame with <strong>0 shuffle</strong>! (Warning: never broadcast a 2GB table or Driver/Executors OOM!)",
          "• <strong><code>cache()</code> vs <code>persist()</code>:</strong> <code>cache()</code> = <code>MEMORY_AND_DISK</code>. Caching a huge DataFrame used only <em>once</em> wastes RAM and causes GC slowdowns!"
        ],
        codeLang: "PySpark",
        code: `from pyspark.sql import functions as F

# 1. Broadcast small lookup table (zero shuffle of big fact table!)
enriched = big_fact.join(F.broadcast(small_dim), on="territory_id", how="left")

# 2. Cache ONLY when reused across multiple outputs, then unpersist
enriched.cache()
enriched.filter(F.col("status") == "OK").coalesce(8).write.parquet("s3://refined/ok/")
enriched.filter(F.col("status") == "BAD").write.parquet("s3://quarantine/bad/")
enriched.unpersist()`,
        trap: "Interviewer Trap: 'What is Spark 3+ AQE (Adaptive Query Execution)?' Answer: AQE re-optimizes the physical plan at runtime—auto-coalescing tiny shuffle partitions, converting Sort-Merge Join to Broadcast Join if one side filters down small, and splitting skewed partitions automatically."
      },
      {
        id: "5.3",
        round: "r2",
        tags: [],
        mins: "25 min",
        title: "5.3 PySpark Coding Pattern 1: Explicit StructType, Bad-Record Quarantine & Parquet Write",
        spoken: "In production PySpark, I avoid inferSchema=True because it reads the whole file twice and guesses types inconsistently. Instead, I pass an explicit StructType schema with PERMISSIVE mode and _corrupt_record so malformed vendor rows are routed to a quarantine S3 path while clean rows write as partitioned Parquet.",
        intuition: [
          "<strong>Memorize this 4-step pattern:</strong> <code>StructType -> spark.read.option('mode','PERMISSIVE').schema(s).csv(...) -> split _corrupt_record IS NULL vs NOT NULL -> write Parquet</code>."
        ],
        codeLang: "PySpark",
        code: `from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("amount", DoubleType(), True),
    StructField("order_date", StringType(), True),
    StructField("_corrupt_record", StringType(), True),
])

raw = (spark.read.option("header", True)
       .option("mode", "PERMISSIVE")
       .option("columnNameOfCorruptRecord", "_corrupt_record")
       .schema(schema).csv("s3://raw/orders.csv"))

raw.cache()
raw.filter(F.col("_corrupt_record").isNotNull()).write.mode("append").parquet("s3://quarantine/orders/")
(raw.filter(F.col("_corrupt_record").isNull()).drop("_corrupt_record")
    .write.mode("overwrite").partitionBy("order_date").parquet("s3://refined/orders/"))
raw.unpersist()`,
        trap: "Interviewer Trap: Remember to drop '_corrupt_record' before writing clean data to Silver/Refined, and unpersist raw after splitting!"
      },
      {
        id: "5.4",
        round: "r2",
        tags: [],
        mins: "25 min",
        title: "5.4 PySpark Coding Pattern 2: Flatten JSON, Window Dedup, Top-N & Left Anti Join",
        spoken: "To flatten nested arrays in PySpark, I use explode_outer so records with empty or null arrays aren't dropped like inner explode does. For dedup and Top-N, I define a Window.partitionBy().orderBy() spec and filter on row_number() or dense_rank(). To find unmatched rows cleanly, I use how='left_anti' instead of NOT IN.",
        intuition: [
          "<strong>Pass join column as a string (<code>on='doctor_id'</code>)</strong>—if you write <code>df1.id == df2.id</code>, PySpark keeps TWO duplicate <code>id</code> columns in the result!"
        ],
        codeLang: "PySpark",
        code: `from pyspark.sql import functions as F
from pyspark.sql.window import Window

# 1. Flatten JSON arrays without losing empty-array rows
flat = df.withColumn("item", F.explode_outer("items")) \\
         .select("order_id", F.col("item.sku").alias("sku"), F.col("item.qty").alias("qty"))

# 2. Deduplicate keeping latest row
w = Window.partitionBy("doctor_id").orderBy(F.col("updated_at").desc(), F.col("event_id").desc())
dedup = df.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") == 1).drop("rn")

# 3. Find rows in A missing from B (Left Anti Join)
missing = df_a.join(df_b, on="doctor_id", how="left_anti")

# 4. Spark SQL is equally valid in Round 2!
df.createOrReplaceTempView("calls")
res = spark.sql("SELECT territory_id, SUM(call_count) AS total FROM calls GROUP BY 1")`,
        trap: "Interviewer Trap: In live PySpark coding, if you forget a PySpark method name (like datediff or coalesce), you can legitimately register createOrReplaceTempView() and write Spark SQL!"
      },
      {
        id: "5.5",
        round: "r2",
        tags: [],
        mins: "20 min",
        title: "5.5 Spark Troubleshooting: Data Skew (99% Stuck), Driver OOM & Executor OOM",
        spoken: "If a Spark job stalls at 99% on one task, I check Spark UI -> Stages -> Summary Metrics to confirm Data Skew (e.g., 199 tasks finish in seconds while 1 task reads 50GB due to NULL keys or one giant key). I fix skew by filtering/isolating NULL keys, turning on AQE skewJoin, or two-stage key salting. Driver OOM happens from collect() or toPandas() on big data; Executor OOM happens from wide shuffles or non-broadcast joins with too little memory.",
        intuition: [
          "<strong>Two-Stage Salting in 2 lines:</strong> Add random salt <code>0..N-1</code> to the group key -> partial <code>groupBy(key, salt).agg(...)</code> -> drop salt and do final <code>groupBy(key).agg(...)</code>. Splits 1 giant hot partition across N workers!",
          "<strong>Avoid Python UDFs:</strong> Regular Python UDFs serialize row-by-row between JVM and Python. Always prefer built-in <code>pyspark.sql.functions</code>."
        ],
        codeLang: "PySpark (Skew)",
        code: `# 1. Never do: df.collect() or df.toPandas() on 100GB -> Driver OOM!
# 2. Check Spark UI -> Stage Summary -> Max task time vs Median task time
# 3. Salting skewed key for GROUP BY:
salted = df.withColumn("salt", (F.rand() * 10).cast("int"))
step1  = salted.groupBy("territory_id", "salt").agg(F.sum("qty").alias("part_sum"))
final  = step1.groupBy("territory_id").agg(F.sum("part_sum").alias("total_qty"))`,
        trap: "Interviewer Trap: 'How do you fix Executor OOM?' (1) Increase shuffle partitions (spark.sql.shuffle.partitions) so each partition is ~128–256MB instead of 2GB, (2) Switch from regular UDFs / unnecessary cache(), (3) Check skew or move to G.2X / slightly higher memoryOverhead."
      },
      {
        id: "5.6",
        round: "r2",
        tags: ["v6"],
        mins: "20 min",
        title: "5.6 Databricks Lakehouse, Delta ACID & Your Step Functions -> Databricks Migration Story",
        spoken: "Databricks separates a managed Control Plane (UI, Workflows, Notebooks) from the Data Plane running in our own AWS account, and stores data in Delta Lake—Parquet files backed by a JSON _delta_log enabling ACID transactions, MERGE INTO upserts, and Time Travel. In my Product Metrics pipeline at TCS, the high-volume source data lived in Databricks, and pulling large payloads out to AWS Step Functions hit API rate limits. So I migrated the orchestration from AWS Step Functions into Databricks Workflows—co-locating compute directly with the data, eliminating API limits, and centralizing all job logs in one place.",
        intuition: [
          "<strong>THIS IS YOUR #1 DIFFERENTIATOR STORY ON <code>v6</code>!</strong> Practice saying those exact 3 reasons aloud:",
          "1. <strong>Data Gravity:</strong> High-volume source team data already lived in Databricks.",
          "2. <strong>API Limits Fixed:</strong> Pulling large metrics datasets into AWS Step Functions hit API throttling/payload issues.",
          "3. <strong>Unified Observability:</strong> Moving orchestration to <strong>Databricks Workflows</strong> put compute, retries, and centralized logs in one single platform."
        ],
        codeLang: "Delta MERGE",
        code: `from delta.tables import DeltaTable

target = DeltaTable.forName(spark, "conformed.product_metrics")
(target.alias("t")
 .merge(updates_df.alias("s"), "t.metric_id = s.metric_id")
 .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")
 .whenNotMatchedInsertAll()
 .execute())`,
        trap: "Interviewer Trap: 'What is the difference between plain Parquet and Delta Lake?' Plain Parquet has NO transaction log—concurrent reads/writes fail or leave partial corrupt files. Delta adds _delta_log JSON transactions for ACID, MERGE upserts, schema enforcement, and Time Travel."
      }
    ]
  },
  {
    id: "m6",
    week: "Week 6 · Module 6",
    title: "Kafka Basics, Governance, CI/CD, Tableau & Hello App Store",
    goal: "Lock down the remaining v6 skills (Apache Kafka Basics, Data Governance & IAM Security, CloudWatch Monitoring, GitHub Actions/CodePipeline, Tableau) plus your 60-sec Hello App Store pitch.",
    tasks: [
      {
        id: "6.1",
        round: "r1",
        tags: [],
        mins: "15 min",
        title: "6.1 Apache Kafka (Basics Only): Topics, Partitions, Offsets, Producers & Consumer Groups",
        spoken: "Apache Kafka is a distributed event streaming platform that decouples real-time producers from consumers. Producers publish messages to Topics, which are split into ordered immutable Partitions for parallelism. Every message inside a partition gets a sequential Offset, and Consumers read inside Consumer Groups—where each partition is assigned to at most one consumer in the group so ordering within a partition is preserved.",
        intuition: [
          "<strong>Remember why <code>v6</code> says <code>Apache Kafka (Basics)</code>:</strong> You don't need to pretend you administer 20-broker Kafka clusters—just know these <strong>5 building blocks</strong> clearly:",
          "• <strong>Producer:</strong> App/service pushing events (optionally with a partition key so e.g. same <code>doctor_id</code> always lands in same partition).",
          "• <strong>Topic & Partition:</strong> Topic = logical stream; Partition = physical ordered log enabling parallel reads.",
          "• <strong>Offset:</strong> Sequential message position ID committed by consumers so restarts resume without losing data.",
          "• <strong>Consumer Group:</strong> Multiple consumers share work (1 partition = max 1 consumer within the same group; scaling consumers beyond partition count leaves extras idle!)."
        ],
        codeLang: "Kafka Concepts",
        code: `Producer --(key hash)--> Topic "rx-events"
                           ├── Partition 0: [off 0][off 1][off 2] --> Consumer A (Group 1)
                           └── Partition 1: [off 0][off 1]        --> Consumer B (Group 1)
# Note: Separate Group 2 can independently re-read the same Topic from offset 0!`,
        trap: "Interviewer Trap: 'If a Topic has 3 partitions and a Consumer Group has 5 consumers, how many consumers receive data?' Answer: Only 3—the other 2 sit idle because one partition cannot be shared inside the same consumer group."
      },
      {
        id: "6.2",
        round: "r1",
        tags: ["v6"],
        mins: "20 min",
        title: "6.2 Data Governance, IAM Security, Monitoring/Logging & Idempotent Data Quality",
        spoken: "I build pipelines to be idempotent—re-running the same batch never creates duplicates—using date-partition overwrites or transactional MERGE/COPY. For governance and security, we enforce least-privilege IAM roles, restrict S3 access, validate row counts, nulls, and schema before loading Conformed/Reporting layers, and track job health and failure alerts through AWS CloudWatch logs and alarms.",
        intuition: [
          "<strong>Hits 3 mandatory Accenture JD bullets:</strong> Data Quality checks + Data Governance/Security + Monitoring & Logging via CloudWatch.",
          "<strong>4 Quick Data Quality Checks to Name:</strong> (1) Null check on primary keys, (2) Duplicate key check, (3) Schema/data-type validation, (4) Source-vs-target row count reconciliation."
        ],
        codeLang: "DQ Check",
        code: `# Simple reusable PySpark Data Quality Gate before Gold/Redshift load
assert df.filter(F.col("doctor_id").isNull()).count() == 0, "Null primary keys detected!"
assert df.count() > 0, "Empty batch file!"`,
        trap: "Interviewer Trap: 'What happens if an upstream file arrives 2 days late?' Answer: We use a rolling lookback window (e.g., last 3–7 days) with idempotent MERGE/dedup rather than strict today-only filtering."
      },
      {
        id: "6.3",
        round: "r1",
        tags: [],
        mins: "15 min",
        title: "6.3 CI/CD (GitHub Actions, AWS CodePipeline), Git Flow & Tableau Optimization",
        spoken: "We follow feature-branch Git workflows tied to Jira tickets: code is linted and tested automatically via GitHub Actions on Pull Requests, then deployed cleanly through AWS CodePipeline across Dev, QA, and Prod. On Tableau dashboards, we never query raw data directly—we serve pre-aggregated Gold Reporting tables with Redshift Sort/Dist keys and scheduled extracts so executive dashboards stay fast.",
        intuition: [
          "<strong>Git Basics to Know:</strong> Feature branch -> PR review -> merge to <code>develop/main</code>. If asked <code>git merge</code> vs <code>git rebase</code>: merge preserves exact branch history with a merge commit; rebase replays your commits cleanly onto the tip of main (never rebase shared public branches!)."
        ],
        codeLang: "CI/CD Flow",
        code: `feature/JIRA-101 -> Pull Request -> GitHub Actions (lint + pytest) -> Peer Review
   -> Merge -> AWS CodePipeline deploys Dev -> QA -> Prod`,
        trap: "Interviewer Trap: 'Tableau dashboard is slow—how do you fix it as a Data Engineer?' Answer: Pre-aggregate Reporting tables to exact dashboard grain, align Redshift Sort/Dist keys to dashboard filters, and switch heavy live connections to scheduled post-ETL Extracts."
      },
      {
        id: "6.4",
        round: "r2",
        tags: ["v6"],
        mins: "15 min",
        title: "6.4 Personal Project Pitch: Hello App Store (Python + GitHub Actions REST API + SHA-256 + QR)",
        spoken: "As a weekend open-source automation project, I built Hello App Store—a public storefront hosting 8 lightweight apps for Android TV, tablets, and phones based on CleanYourTV, with QR-code and direct link installs and persistent low-latency wireless phone-to-TV control. From a Data Engineering angle, I built a scheduled Python ETL pipeline on GitHub Actions that calls GitHub REST APIs, verifies SHA-256 file checksums, parses release metadata, and auto-publishes a clean JSON catalog.",
        intuition: [
          "<strong>Why this framing is bulletproof:</strong> Keep 80% of your pitch on the <strong>Python REST API + SHA-256 verification + automated JSON sync + GitHub Actions CI/CD</strong>, and clearly call it an <strong>open-source weekend hobby project</strong> so conservative service-based HRs never worry about side-business distraction!"
        ],
        codeLang: "Python API Pattern",
        code: `# Pattern from Hello App Store sync_upstream.py (REST API + SHA-256 integrity)
import hashlib, json, urllib.request

req = urllib.request.Request(api_url, headers={"Accept": "application/vnd.github+json"})
with urllib.request.urlopen(req, timeout=30) as resp:
    release = json.loads(resp.read().decode("utf-8"))
# Parse version, download asset, verify SHA-256 checksum == expected before updating apps.json`,
        trap: "Interviewer Trap: 'Isn't that an Android project? Why did you put it on a Data Engineer resume?' Answer: Because behind the storefront is a fully automated Python + GitHub Actions REST API ingestion and SHA-256 metadata validation pipeline—I love automating clean pipelines end-to-end."
      }
    ]
  },
  {
    id: "m7",
    week: "Week 7 · Module 7",
    title: "Behavioral, STAR & HR Scripts (100% v6 Aligned)",
    goal: "Speak every HR & Managerial answer smoothly in 60–90 seconds without stumbling or contradicting v6.",
    tasks: [
      {
        id: "7.1",
        round: "r1",
        tags: ["v6"],
        mins: "20 min",
        title: "7.1 90-Second 'Tell Me About Yourself' Script (Memorize Verbatim!)",
        spoken: "Hi, I'm Lakhbeer Shah, a Databricks Certified Data Engineer with 5+ years of experience at TCS building scalable AWS and SQL data pipelines. For the first 4 years on our US Pharmaceutical Analytics project, I built an event-driven ETL pipeline using S3, AWS Glue, Athena, Lambda COPY, and Amazon Redshift across Staging, Conformed, and Reporting Snowflake Schema layers—reducing SQL query execution time by 70% and cutting AWS costs up to 20%. I also migrated our high-volume Product Metrics pipeline from AWS Step Functions to Databricks Workflows to avoid API limits and centralize logs. Over the past year, I've been working on a Pharma Sales Rep Route Optimization pipeline using EventBridge, Redshift, Veeva, Amazon Location Service, an internal ECS-hosted OSRM service, and AWS Glue PySpark feeding rep schedules to Salesforce. Alongside client delivery, I mentor junior engineers through KT and code reviews, and now I'm looking to bring this hands-on AWS, PySpark, and SQL ownership to a growth-oriented Senior Data Engineer role.",
        intuition: [
          "<strong>Notice how clean this is:</strong> Covers your exact <code>4 yrs + 1 yr</code> project split, every major keyword (<code>AWS, Glue, Athena, Redshift, Snowflake Schema, Databricks Workflows, PySpark, SQL, 70%, 20%, Mentoring</code>), and ZERO unverified claims."
        ],
        codeLang: "Speaking Cue",
        code: `Structure (90 sec total):
0-15s: Intro (5+ yrs TCS, Databricks Certified DE, AWS + SQL + PySpark)
15-45s: Project 1 (4 yrs: S3->Glue->Athena->Lambda->Redshift, 70% SQL tuning, 20% cost cut) + Product Metrics (Step Functions->Databricks)
45-70s: Project 2 (1 yr current: Route Opt - EventBridge, Location+OSRM on ECS, Glue PySpark -> Salesforce)
70-90s: Leadership (Mentoring/KT/cross-functional) + Why looking to switch`,
        trap: "Interviewer Trap: Stick strictly to the exact v6 resume stack (AWS, Redshift, Databricks, PySpark, Athena, Kafka Basics)—never drift into unverified tools!"
      },
      {
        id: "7.2",
        round: "r2",
        tags: ["v6"],
        mins: "20 min",
        title: "7.2 STAR Stories: Production SLA Incident & Mentoring / Non-Technical Stakeholders",
        spoken: "Incident Story: One morning before US business hours, an upstream vendor drop contained malformed records with null primary keys, threatening our Tableau SLA. Using CloudWatch logs and Athena queries on S3 Refined Parquet, I quickly isolated the bad batch file, routed malformed rows out while enforcing pre-load null validation in Glue, re-ran the idempotent Redshift COPY load, updated stakeholders on ServiceNow within SLA, and added automated CloudWatch failure alerts permanently. Mentoring Story: During GitHub PR reviews, a junior wrote SELECT * and put a LEFT JOIN right-table filter inside WHERE. Instead of just rejecting the PR, I paired with them for 20 minutes walking through the EXPLAIN plan and fixing both—cutting runtime drastically and raising team code quality.",
        intuition: [
          "<strong>Always use STAR (Situation -> Task -> Action -> Result):</strong> Keep Situation + Task under 20 seconds; spend 60% of your answer on YOUR specific Action and measurable Result."
        ],
        codeLang: "Managerial Answers",
        code: `Non-Technical Stakeholders:
  -> Drop jargon ('shuffle', 'sort keys'). Translate to business impact:
     "By reorganizing how sales tables are stored, Monday Tableau reports drop from 2 mins to under 10s."
Why Leaving TCS / Why Accenture or Infosys?:
  -> "After 5+ great years in TCS Pharma accounts, I want broader enterprise multi-client AWS & Databricks
     Lakehouse transformation exposure where I can grow into a Lead Data Engineer role."`,
        trap: "Interviewer Trap: Never badmouth TCS, your manager, or teammates when asked why you're switching—stay positive and growth-focused."
      },
      {
        id: "7.3",
        round: "r1",
        tags: ["v6"],
        mins: "15 min",
        title: "7.3 HR Rapid Fire: Immediate Joiner Notice Period & Education Verification",
        spoken: "I hold a full-time 4-year B.Tech in Computer Science & Engineering from PDM University (Delhi NCR, 2017–2021 — 16 years full-time education), I am based in Delhi NCR and open to relocating to Pune or anywhere in India, and I am ready for immediate joining.",
        intuition: [
          "<strong>Be crystal clear with HR on call #1:</strong> Know your exact LWD / notice status / release date honestly so there are zero surprises during background verification or offer rollout."
        ],
        codeLang: "Quick HR Checklist",
        code: `1. Total Exp: 5+ Years (Oct 2021 - Present at TCS as Systems Engineer / Data Engineer)
2. Education: B.Tech CSE (2017-2021), PDM University - Full-Time (16 Years) -> Passes 15-yr filter
3. Certifications: Databricks Certified Data Engineer Associate (2026), Salesforce AI Associate (2024)
4. Location: Delhi, India (Open to Relocate: Pune / PAN India)`,
        trap: "HR Trap: Never exaggerate your notice period readiness—have your exact LWD or release timeline ready in one clear sentence."
      }
    ]
  },
  {
    id: "m8",
    week: "Week 8 · Module 8",
    title: "Timed Mock Interview Sprints (Round 1 + Round 2 Readiness)",
    goal: "Simulate real 45-minute Accenture & Infosys interviews under timer pressure before appearing for live rounds.",
    tasks: [
      {
        id: "8.1",
        round: "r1",
        tags: ["v6"],
        mins: "30 min",
        title: "8.1 Mock Sprint 1: Rapid-Fire Spoken Theory (12 Questions in 25 Minutes)",
        spoken: "Speak answers out loud for all 12 without reading notes: (1) INNER vs LEFT JOIN + NULLs, (2) SQL Execution Order, (3) Star vs Snowflake Schema & SCD2, (4) Redshift DISTKEY vs SORTKEY, (5) 70% SQL optimization walkthrough, (6) S3->Glue->Athena->Lambda COPY->Redshift flow, (7) Step Functions -> Databricks Workflows migration, (8) Location Service vs ECS OSRM, (9) Spark Narrow vs Wide & Shuffle, (10) repartition vs coalesce & Broadcast Join, (11) Kafka Topic/Partition/Consumer Group, (12) IAM + CloudWatch monitoring.",
        intuition: [
          "<strong>Rule:</strong> If you hesitate more than 10 seconds on any of the 12 questions, uncheck its earlier sub-task and review it once more before applying to top tier companies."
        ],
        codeLang: "Pass Criteria",
        code: `Scorecard:
10-12 / 12 smooth & natural -> Round 1 READY!
< 9 / 12 -> Review weak sub-task spoken boxes aloud twice today.`,
        trap: "Tip: Record yourself on your phone for 2 minutes answering 'Tell me about yourself' and '70% tuning'—listening back immediately fixes filler words ('um', 'basically')."
      },
      {
        id: "8.2",
        round: "r2",
        tags: ["python"],
        mins: "45 min",
        title: "8.2 Mock Sprint 2A: Live Coding — 2 Python Array/Dict + 2 SQL Queries (Timed!)",
        spoken: "Solve on blank Notepad / VS Code with zero autocomplete: Python 1 = Second Largest in array without sorting; Python 2 = Group/dedup list of dicts by ID keeping latest updated_at (or Two Sum); SQL 1 = Top 2 salaries per department using DENSE_RANK(); SQL 2 = Deduplicate table with ROW_NUMBER() + tie-breaker.",
        intuition: [
          "<strong>Golden Round 2 Rule:</strong> Talk BEFORE typing! Say: 'I'll clarify edge cases (empty list / duplicates), walk through a quick 3-element dry run, write clean code, and share time complexity.'"
        ],
        codeLang: "45-Min Drill",
        code: `Minutes 00-10: Python Problem 1 (Array) + Dry Run
Minutes 10-22: Python Problem 2 (HashMap/Dict) + Edge Cases
Minutes 22-34: SQL Query 1 (DENSE_RANK / LAG)
Minutes 34-45: SQL Query 2 (ROW_NUMBER Dedup + Explain Plan Note)`,
        trap: "Interviewer Trap: Silent coding makes interviewers nervous—always narrate what your loop or CTE is doing!"
      },
      {
        id: "8.3",
        round: "r2",
        tags: ["v6"],
        mins: "45 min",
        title: "8.3 Mock Sprint 2B: Live PySpark Coding + End-to-End Architecture Whiteboard",
        spoken: "Solve on blank editor: PySpark 1 = Read CSV with explicit StructType + quarantine bad rows + write partitioned Parquet; PySpark 2 = Join big fact with small dim via broadcast + Window row_number dedup. Then spend 15 mins explaining Project 1, Project 2 (Route Optimization), Product Metrics (Databricks Workflows), and Hello App Store end-to-end.",
        intuition: [
          "<strong>Remember:</strong> If you blank on a PySpark function syntax mid-interview, say 'I'll double-check the exact method name or express this cleanly in Spark SQL via createOrReplaceTempView'—interviewers appreciate clarity over guessing fake syntax."
        ],
        codeLang: "Final Pre-Interview",
        code: `Night-Before-Interview 15-Min Ritual:
1. Open 'v6 Resume Stories' tab in this hub
2. Read the 5 stories aloud once
3. Trace Two Sum + Second Largest + DENSE_RANK + Broadcast Join once
4. Sleep on time—calm delivery wins Round 2!`,
        trap: "Final Reminder: Use Resume v6 (Lakhbeer_Shah_Data_Engineer_Resume_v6.pdf) consistently across Naukri, LinkedIn, Accenture, and Infosys portals."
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
    title: "Story 2: Event-Driven AWS ETL Pipeline & Redshift DW (Project 1 · 2021–2025, 4 yrs)",
    meta: "S3 Raw -> Email Alert -> AWS Glue (Parquet) -> S3 Refined -> Athena / Lambda COPY -> Redshift -> Tableau",
    points: [
      "Multi-source files land in S3 Raw -> fire automated email notifications and AWS Glue ETL jobs (null handling, cleaning, partitioned Parquet output) into S3 Refined.",
      "Analysts run quick ad-hoc S3 checks directly via Amazon Athena, while S3 Refined triggers AWS Lambda to execute parallel Redshift COPY loads.",
      "Redshift organizes data into Staging -> Conformed -> Reporting (Snowflake Schema, SCD 1 & 2) powering Tableau KPI dashboards—cutting runtime and AWS costs up to 20%."
    ]
  },
  {
    title: "Story 3: Product Metrics Pipeline — AWS Step Functions to Databricks Workflows",
    meta: "Experience Bullet 3 · Data Gravity · API Limits · Centralized Observability",
    points: [
      "Context: High-volume Product Metrics source data resided in Databricks, while legacy orchestration ran in AWS Step Functions.",
      "Trade-off Decision: Pulling large metrics payloads from Databricks into AWS triggered API rate-limit issues. I led migrating orchestration into Databricks Workflows to co-locate compute near source data.",
      "Result: Eliminated cross-platform API throttling and centralized job orchestration, retries, and logs inside Databricks."
    ]
  },
  {
    title: "Story 4: Sales Rep Route Optimization Pipeline (Project 2 · 2025–Present, 1 yr)",
    meta: "EventBridge · Lambda/SQL · Redshift · Veeva · Location Service · Internal ECS OSRM · Glue PySpark · Salesforce",
    points: [
      "Amazon EventBridge triggers monthly territory refreshes and incremental hourly re-optimizations via Lambda & SQL reading DT, Opportunity, email/call history, address, and Veeva feeds from Redshift.",
      "Geocodes doctor, hospital, and TM addresses via Amazon Location Service, then calls an internal ECS-hosted OSRM service for drive-time matrices—avoiding paid API rate limits.",
      "Tunes AWS Glue PySpark transforms (partitioning, caching, broadcast joins) on Staging-to-Refined outputs feeding an upstream greedy model, syncing final rep schedules to Salesforce Territory Manager."
    ]
  },
  {
    title: "Story 5: Hello App Store & QR Distribution (Personal Open-Source Project)",
    meta: "Python · GitHub Actions · REST API · SHA-256 · JSON · GitHub Pages · CleanYourTV",
    points: [
      "Built an open-source public storefront hosting 8 lightweight apps (CleanYourTV base) for Android TV, tablets, and phones with QR-code / direct link installs and persistent low-latency wireless TV remote control.",
      "Data Engineering Core: Automated scheduled Python + GitHub Actions pipeline calling GitHub REST APIs, validating APK SHA-256 checksums, and syncing structured JSON metadata (apps.json)—zero ads, zero tracking.",
      "Interview Tip: Frame cleanly as a weekend open-source automation project showcasing end-to-end Python & CI/CD rigor."
    ]
  }
];
