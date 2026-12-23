// Part 1: Priority-Sorted Question-Wise Data Engineer Interview Hub (v6 + Sumit Mittal Style + Service-Based DE)
// Topics 1-3: Spark & PySpark (22 Qs), Python Core & Coding (13 Qs), SQL & Redshift (14 Qs) = 49 Qs
// Tiers: p1 = Must-Know (90% Guaranteed), p2 = Core (Expected Round 1-2), p3 = Bonus (Edge Cases)

window.PREP_MODULES_PART1 = [
  {
    id: "spark",
    week: "Topic 1 · 22 Questions",
    title: "Spark, PySpark Architecture, Tuning & Live Coding",
    goal: "Related concepts grouped together (Architecture -> Plans/Lazy -> Execution/Joins -> Skew/OOM -> Delta/Databricks -> Live PySpark Coding).",
    tasks: [
      {
        id: "1.1",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        diagram: "spark_arch",
        mins: "5 min",
        title: "Q1. How does Spark architecture work behind the scenes when you submit a job?",
        spoken: "Whenever we submit a Spark application, the Driver program starts first inside a JVM and initializes SparkSession. Before touching any cluster compute, Spark reads our DataFrame or SQL code into an Unresolved Logical Plan and validates column and table names against the Catalog to build a Resolved Logical Plan. Next, the Catalyst Optimizer applies rule-based and cost-based optimizations—like predicate pushdown and projection pruning—to choose the best Physical Plan. That Physical Plan becomes a DAG of stages split by shuffle boundaries, and the Cluster Manager allocates Worker Executors where parallel tasks process partitions in memory.",
        intuition: [
          "<strong>4 Catalyst Plan Stages:</strong> Unresolved Logical &rarr; Catalog Validation &rarr; Resolved Logical &rarr; Optimized Logical &rarr; Physical Plans.",
          "<strong>Driver vs Executors:</strong> Driver coordinates DAG &amp; SparkSession; Executors hold partitioned data in RAM and execute tasks."
        ],
        codeLang: "text",
        code: `Code (DataFrame / SQL)
  -> Unresolved Logical Plan -> Catalog Validation -> Resolved Logical Plan
  -> Catalyst Optimizer (Predicate Pushdown + Column Pruning)
  -> Physical Plan (Winner via Cost Model) -> DAG -> Stages -> Tasks on Executors`,
        trap: "Interviewer asks: Does Catalyst check column spelling before running cluster jobs? Yes—AnalysisException fails at Catalog validation before Executors do work!"
      },
      {
        id: "1.2",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q2. Why is Spark called Lazy, and how do Lazy Evaluation, Catalyst Optimizer & Tungsten help?",
        spoken: "Spark transformations like filter, select, and withColumn are lazy because they do not run immediately—they just append steps to a logical plan, and execution begins only when an Action like count or write is triggered. Suppose I load a wide table and put a filter on state = 'NY' at step 10 after joins. Because Spark is lazy, the Catalyst Optimizer inspects the entire plan upfront and uses Predicate Pushdown to push filters straight down to the Parquet/S3 scan, plus Column Pruning to skip unused columns. Combined with Project Tungsten's off-heap binary memory management and whole-stage code generation, queries run dramatically faster with minimal shuffle.",
        intuition: [
          "<strong>Catalyst Optimizer:</strong> Logical + Physical query optimizer (Predicate Pushdown &amp; Column Pruning).",
          "<strong>Project Tungsten:</strong> Off-heap binary memory layout + cache-friendly CPU codegen (avoids slow JVM garbage collection)."
        ],
        codeLang: "python",
        code: `df = (spark.read.parquet("s3://refined/claims/")
      .select("rx_id", "amount", "state") # Column pruning
      .filter("state = 'NY'"))             # Predicate pushed down to Parquet
df.write.mode("overwrite").parquet("s3://reporting/ny_claims/") # Action runs plan`,
        trap: "Name 3 Actions vs Transformations: Actions trigger execution (count, collect, write, show, take); Transformations stay lazy (filter, select, join, groupBy)."
      },
      {
        id: "1.3",
        round: "r1",
        tier: "p1",
        tags: [],
        mins: "3 min",
        title: "Q3. What is the unique feature of SparkSession compared to older SparkContext or HiveContext?",
        spoken: "In Spark 1.x we had to manually initialize separate contexts—SparkContext for core RDDs, SQLContext for DataFrames, and HiveContext for Hive tables. Starting in Spark 2.0, SparkSession serves as a single unified umbrella entry point wrapping SparkContext, SQLContext, and HiveContext under one object. With one spark session we can read Parquet, run SQL, manage cluster configs, and still access the underlying SparkContext whenever needed via spark.sparkContext.",
        intuition: [
          "<strong>Keyword to dictate:</strong> &ldquo;Unified umbrella entry point introduced in Spark 2.0.&rdquo;",
          "<strong>Wraps:</strong> <code>SparkContext</code> + <code>SQLContext</code> + <code>HiveContext</code>."
        ],
        codeLang: "python",
        code: `spark = SparkSession.builder.appName("PharmaETL").enableHiveSupport().getOrCreate()
sc = spark.sparkContext`,
        trap: "Can two SparkSessions share a cluster context cleanly? Yes, spark.newSession() gives isolated temp views/configs on the same underlying SparkContext."
      },
      {
        id: "1.4",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        diagram: "jobs_stages_tasks",
        mins: "5 min",
        title: "Q4. Explain Jobs, Stages & Tasks — For 2 Wide Transforms, 1 Action & 2 GB data, how many Jobs, Stages & Tasks?",
        spoken: "In Spark execution, 1 Action creates 1 Job. Each Wide Transformation like groupBy or join requires a network shuffle and creates a Stage boundary, so N wide transformations yield N + 1 Stages. Finally, inside each stage, Spark launches 1 parallel Task per data partition. Since Spark's default split size is 128 MB, 2 GB (2048 MB) divided by 128 MB equals 16 partitions. So for 1 Action, 2 Wide Transformations, and 2 GB of data: Spark creates 1 Job, 3 Stages, and 16 parallel Tasks per stage (48 task executions total).",
        intuition: [
          "<strong>Golden Formula:</strong> Actions = Jobs (<strong>1</strong>) | Wide + 1 = Stages (2+1=<strong>3</strong>) | 2048 MB / 128 MB = <strong>16 partitions = 16 tasks per stage</strong>.",
          "Always clarify: <em>16 tasks per stage</em> (not 16 tasks across the entire job)."
        ],
        codeLang: "text",
        code: `1 Action             -> 1 Job
2 Wide Transforms    -> 3 Stages (Shuffle splits stages)
2 GB / 128 MB split  -> 16 Partitions -> 16 Tasks per Stage`,
        trap: "Why didn't narrow filter() or select() increase Stage count? Narrow transformations run inside the same partition with zero shuffle."
      },
      {
        id: "1.5",
        round: "r1",
        tier: "p1",
        tags: [],
        mins: "3 min",
        title: "Q5. What is the difference between Narrow and Wide Transformations? Give examples.",
        spoken: "In a Narrow Transformation, each input partition feeds only one output partition locally on the same executor—there is zero network shuffle and the partition count stays unchanged; examples are filter, select, map, and withColumn. In a Wide Transformation, computing the output requires combining keys from multiple partitions across worker nodes, triggering an expensive disk and network shuffle and starting a new Stage; examples are groupBy, join, distinct, orderBy, and repartition.",
        intuition: [
          "<strong>Narrow (Same Stage, 0 Shuffle):</strong> <code>filter</code>, <code>select</code>, <code>withColumn</code>, <code>coalesce</code>.",
          "<strong>Wide (New Stage, Full Shuffle):</strong> <code>groupBy</code>, <code>join</code>, <code>repartition</code>, <code>orderBy</code>."
        ],
        codeLang: "",
        code: "",
        trap: "Is coalesce(shuffle=False) narrow or wide? Narrow (merges partitions locally without network shuffle); repartition() is always Wide!"
      },
      {
        id: "1.6",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        diagram: "broadcast_vs_smj",
        mins: "4 min",
        title: "Q6. How does a Broadcast Join avoid shuffling? Broadcast Join vs Sort-Merge Join?",
        spoken: "Normally when joining two huge tables, Spark shuffles both datasets across executors by join key, causing heavy network and disk I/O. When one dataset is small—like a doctor or territory dimension under 10 MB to 100 MB—Broadcast Join sends a full read-only copy of that small table to every Executor's memory. Now each Executor joins its local partitions of the huge fact table directly in RAM without moving a single byte of the big table. If both tables are too large to fit in executor RAM, Spark falls back to Sort-Merge Join, shuffling and sorting both sides by key.",
        intuition: [
          "<strong>Broadcast Join:</strong> Tiny table copied to all Executors &rarr; <strong>0 Big-Table Shuffle</strong>.",
          "<strong>Sort-Merge Join:</strong> Default for two massive tables &rarr; shuffles and sorts both sides."
        ],
        codeLang: "python",
        code: `from pyspark.sql.functions import broadcast
df_joined = big_fact_df.join(broadcast(small_dim_df), "doctor_id", "left")`,
        trap: "When can Broadcast Join cause Driver OOM? When someone forces broadcast() on a multi-GB table—Spark collects it on the Driver before sending to Executors!"
      },
      {
        id: "1.7",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q7. What is the difference between repartition() and coalesce()? Can we reduce partitions using repartition?",
        spoken: "repartition() performs a full network shuffle using hash or round-robin distribution, so it can scale partitions up or down and produces evenly balanced partitions. coalesce() is meant only for reducing partitions—it avoids a full shuffle by merging existing partitions locally on the same executor. Technically yes, we CAN decrease partitions with repartition(), and we should do so only if partitions are severely skewed and need uniform rebalancing; otherwise, for shrinking tiny files right before writing S3 Parquet, coalesce() is far faster and cheaper.",
        intuition: [
          "<strong>Increase or fix skew:</strong> <code>repartition(n)</code> (full shuffle, balanced).",
          "<strong>Decrease before writing S3 files:</strong> <code>coalesce(n)</code> (no shuffle, fast local merge)."
        ],
        codeLang: "python",
        code: `df.coalesce(4).write.mode("overwrite").parquet("s3://refined/sales/") # Cheap shrink
df_even = df.repartition(16, "region_id")                             # Uniform shuffle`,
        trap: "Gotcha: Using df.coalesce(1).write can push reduced parallelism up into upstream narrow stages unless a shuffle barrier sits earlier!"
      },
      {
        id: "1.8",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        diagram: "part_vs_bucket",
        mins: "4 min",
        title: "Q8. What is the difference between Partitioning and Bucketing in S3 / Spark storage?",
        spoken: "Partitioning physically splits files into nested folders on S3 or HDFS based on column values—for example year=2026/month=12. When our query filters WHERE month = 12, Spark and Athena perform Partition Pruning and skip scanning unrelated folders. However, partitioning on high-cardinality columns like doctor_id creates millions of tiny slow folders. That is where Bucketing helps: Bucketing logically splits rows into a fixed number of bucket files using a hash of the join key inside folders, allowing repeated joins and aggregations on that key to avoid shuffling.",
        intuition: [
          "<strong>Partitioning:</strong> Physical S3 folders (use low-cardinality date/region columns).",
          "<strong>Bucketing:</strong> Fixed hash buckets inside storage (use high-cardinality join keys like <code>doctor_id</code>)."
        ],
        codeLang: "python",
        code: `df.write.partitionBy("call_date").parquet("s3://refined/calls/")
df.write.bucketBy(32, "doctor_id").sortBy("doctor_id").saveAsTable("doctors_bucketed")`,
        trap: "Note: Spark bucketBy() works on managed Hive/Glue metastore tables via saveAsTable(), not bare path writes."
      },
      {
        id: "1.9",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q9. How do you size Executors & CPU cores for 1000 GB data? What if I assign 13 cores to 10 partitions?",
        spoken: "First, assigning 13 CPU cores to a 10-partition job wastes 3 cores completely—since 1 core runs 1 partition task at a time, at most 10 cores stay busy and 3 sit idle; for non-urgent jobs even 5 cores finishes cleanly in 2 waves. Second, to size a 1000 GB job from scratch: at 128 MB per partition we have around 8,000 partitions. Instead of 1-core thin executors or massive 50-core fat executors, best practice is 5 CPU cores per executor for peak HDFS/S3 I/O throughput while avoiding large JVM GC pauses, reserving 1 core per worker node for OS overhead, and sizing executor RAM around 3–4x partition data size plus overhead.",
        intuition: [
          "<strong>13 cores vs 10 partitions:</strong> <strong>3 cores sit completely idle</strong> (1 task = 1 partition max per slot).",
          "<strong>5-Core Sweet Spot:</strong> Avoids Fat Executor GC freezes and Thin Executor zero-shared-cache overhead."
        ],
        codeLang: "text",
        code: `1000 GB / 128 MB = ~8,000 partitions
Assume 10 nodes x (16 cores, 64 GB RAM):
- Reserve 1 core/node for OS -> 15 usable cores/node -> 3 executors x 5 cores/node
- Total ~29 executors (minus Driver) x 5 cores = 145 parallel slots`,
        trap: "Why do >5 cores per executor degrade performance? Concurrent HDFS/S3 disk threads contend and oversized JVM heaps hit long GC pauses."
      },
      {
        id: "1.10",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "3 min",
        title: "Q10. Is inferSchema=True efficient or enforcing an explicit StructType schema? Why?",
        spoken: "Enforcing an explicit StructType schema is always faster and safer in production. With inferSchema=True on CSV or JSON files, Spark launches an extra hidden job to scan records first just to guess types—doubling I/O latency and risking silent corruption like stripping leading zeroes off IDs. With an explicit StructType, Spark parses in a single pass and isolates corrupt rows safely using columnNameOfCorruptRecord or badRecordsPath.",
        intuition: [
          "<code>inferSchema=True</code> = <strong>2 passes</strong> (extra scan job!). Explicit <code>StructType</code> = <strong>1 pass</strong> + schema enforcement."
        ],
        codeLang: "python",
        code: `schema = StructType([StructField("rx_id", StringType(), False), StructField("amt", DoubleType(), True)])
df = spark.read.schema(schema).option("mode", "PERMISSIVE").csv("s3://raw/rx/")`,
        trap: "Does Parquet require StructType? No—Parquet embeds strict schema inside its file footer already."
      },
      {
        id: "1.11",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q11. Why did you migrate Product Metrics workflows from AWS Step Functions to Databricks Workflows? (And how do you debug failures?)",
        spoken: "When upstream Product Metrics tables moved onto Databricks, pulling large datasets back into AWS Step Functions created API limits, brittle orchestration glue, and split logging. Migrating those pipelines natively into Databricks Workflows solved everything: compute and orchestration stayed together, retries and alerts were unified, and debugging got twice as fast. Whenever a Databricks job fails in production, I check the failed Workflow run task, read the Driver stack trace or our custom CloudWatch/DBFS structured logger path, and inspect the Spark UI Stages and Executors tabs to check whether it's an upstream missing column, S3 IAM issue, skew, or OOM.",
        intuition: [
          "<strong>v6 Resume Story:</strong> Moved Step Functions &rarr; Databricks Workflows to eliminate external API pull bottlenecks and centralize logs.",
          "<strong>Debug order:</strong> Failed Workflow task &rarr; Driver logs &rarr; Spark UI Stages (Skew/OOM)."
        ],
        codeLang: "",
        code: "",
        trap: "Keep notebooks modular—split imports/configs, extract helpers, and log input/output row counts at every boundary."
      },
      {
        id: "1.12",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        mins: "5 min",
        title: "Q12. How do you optimize a slow PySpark job and handle Data Skewness (e.g., job stuck at 99%)?",
        spoken: "When a Spark job finishes 199 of 200 tasks in seconds and stalls at 99%, one skewed key—such as NULL or a massive hospital ID—is overloading a single partition. My step-by-step fix is filtering out NULLs before joins, enabling Spark 3 Adaptive Query Execution (AQE) with skewJoin enabled, or applying Key Salting—appending a random salt 0..N to the big table's key and exploding 0..N on the small dimension so the hot key spreads across workers. Alongside skew fixes, I use Broadcast Joins, column pruning, Parquet format, avoid slow row-by-row Python UDFs, and tune shuffle partitions cleanly.",
        intuition: [
          "<strong>5 Optimization Levers:</strong> (1) Broadcast small tables, (2) Filter early + explicit columns, (3) <strong>AQE Skew Join / Salting</strong>, (4) Replace Python UDFs with Spark SQL built-ins, (5) Tune <code>spark.sql.shuffle.partitions</code>."
        ],
        codeLang: "python",
        code: `spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

# Salting formula for extreme skew:
big_salted = big_df.withColumn("s_key", concat(col("key"), lit("_"), floor(rand() * 10)))`,
        trap: "Why are regular Python UDFs slow? Spark must serialize every row out of JVM into Python worker memory and Catalyst treats UDFs as opaque black boxes!"
      },
      {
        id: "1.13",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        diagram: "oom_diagram",
        mins: "4 min",
        title: "Q13. What is the difference between Driver OOM and Executor OOM, and how do you fix each?",
        spoken: "Driver OOM crashes the coordinator node and happens when huge data returns to the Driver—most commonly calling collect() or toPandas() on an unaggregated table, forcing a broadcast join on a multi-GB dataset, or massive query trees. We fix it by removing collect() (use take(20) or direct S3 writes), lowering/controlling broadcast sizes, or raising spark.driver.memory. Executor OOM crashes worker nodes due to skewed partitions, exploding arrays without filtering, over-caching huge DataFrames in RAM, or too little memoryOverhead. We fix it with repartition(), MEMORY_AND_DISK persistence, AQE skew handling, and raising spark.executor.memoryOverhead.",
        intuition: [
          "<strong>Driver OOM:</strong> <code>collect()</code>, <code>toPandas()</code>, giant Broadcast.",
          "<strong>Executor OOM:</strong> Skewed partition, <code>explode()</code> blowup, heavy RAM caching."
        ],
        codeLang: "",
        code: "",
        trap: "Does df.show(20) cause Driver OOM? Only if a single column row string itself is hundreds of MB; normally take(20)/show() pulls just 20 rows."
      },
      {
        id: "1.14",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q14. What is the difference between cache(), persist(), and checkpoint(), and when does caching hurt?",
        spoken: "cache() is simply shorthand for persist(StorageLevel.MEMORY_AND_DISK) on DataFrames (or MEMORY_ONLY on RDDs) so Spark keeps an intermediate DataFrame in memory when reused across multiple Actions instead of recomputing from S3. persist() lets us choose explicit storage tiers like MEMORY_AND_DISK_SER or DISK_ONLY. Unlike cache/persist which keep the full DAG lineage, checkpoint() materializes the DataFrame cleanly to HDFS/S3 and cuts the lineage graph—essential for very deep iterative or streaming DAGs so Driver memory doesn't blow up. Caching HURTS performance when a DataFrame is used only once, doesn't fit in RAM causing heavy GC/spill, or hides partition pruning.",
        intuition: [
          "<strong>Remember:</strong> Always call <code>unpersist()</code> once done so executors reclaim RAM!",
          "<strong>Never cache</strong> a DataFrame read by just 1 Action!"
        ],
        codeLang: "python",
        code: `from pyspark import StorageLevel
reused_df = base_df.filter("active = 1").persist(StorageLevel.MEMORY_AND_DISK)
# ... use in 2+ actions ...
reused_df.unpersist()`,
        trap: "Is cache() lazy or eager? Lazy! It marks the DataFrame to be cached only when the first Action executes."
      },
      {
        id: "1.15",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q15. Explain Spark 3 Adaptive Query Execution (AQE) — what 3 runtime optimizations does it perform?",
        spoken: "Before Spark 3, query optimization happened strictly statically at compile time based on stale or missing table stats. With AQE enabled in Spark 3 and Databricks, Spark dynamically re-optimizes the Physical Plan between Stages using real runtime shuffle statistics. AQE automatically handles three major bottlenecks: dynamically coalescing tiny post-shuffle partitions into balanced sizes, switching a Sort-Merge Join into a faster Broadcast Hash Join mid-flight if filters shrink one side under the threshold, and dynamically splitting skewed partitions during joins.",
        intuition: [
          "<strong>3 AQE Powers:</strong> (1) Coalesce shuffle partitions, (2) Convert Sort-Merge &rarr; Broadcast dynamically, (3) Auto-split Skewed Join partitions."
        ],
        codeLang: "python",
        code: `spark.conf.set("spark.sql.adaptive.enabled", "true")`,
        trap: "Does AQE optimize queries with zero shuffles (narrow only)? No—AQE triggers at Shuffle Exchange stage boundaries!"
      },
      {
        id: "1.16",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q16. What DataFrame write modes exist, and why should you avoid calling withColumn() in a loop?",
        spoken: "The four standard Spark write modes are overwrite, append, ignore, and errorIfExists—and in production we pair overwrite with partitionOverwriteMode='dynamic' so reruns replace only the affected dates. Separately, withColumn() adds or updates columns, such as computing bonus = salary * 0.10. However, calling withColumn() inside a loop 30+ times nests 30 separate Project nodes in the Catalyst plan, slowing Driver planning down drastically; instead, build a list of Column expressions and pass them inside one single select() call.",
        intuition: [
          "<strong>Safe dynamic partition overwrite:</strong> Set <code>spark.sql.sources.partitionOverwriteMode = dynamic</code> so overwrite won't wipe unrelated months!"
        ],
        codeLang: "python",
        code: `spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
df.write.mode("overwrite").partitionBy("call_date").parquet("s3://refined/calls/")`,
        trap: "Without partitionOverwriteMode='dynamic', mode('overwrite') deletes the ENTIRE parent S3 table directory!"
      },
      {
        id: "1.17",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q17. What is Delta Lake in Databricks, how does it provide ACID transactions, and what is Time Travel / OPTIMIZE?",
        spoken: "Plain Parquet on S3 lacks ACID transactions—if a job crashes halfway through overwriting a folder, downstream users see partial or corrupt data. Delta Lake solves this by adding a JSON transaction log (_delta_log) on top of Parquet files in S3. Every commit atomically writes metadata to _delta_log using optimistic concurrency control, guaranteeing ACID isolation, schema enforcement, safe MERGE INTO upserts, and Time Travel queries using VERSION AS OF to audit or roll back bad loads. We also run OPTIMIZE with ZORDER BY to compact small Parquet files and colocate frequently filtered keys.",
        intuition: [
          "<strong>Secret Sauce:</strong> Parquet files + <code>_delta_log/</code> JSON commit log = full ACID on S3 data lakes!",
          "<strong>Databricks commands to name:</strong> <code>MERGE INTO</code>, <code>OPTIMIZE ... ZORDER BY</code> (or Liquid Clustering), <code>VACUUM</code>, <code>VERSION AS OF</code>."
        ],
        codeLang: "sql",
        code: `-- Rollback/Inspect yesterday's snapshot + compact small files:
SELECT * FROM pharma_gold.claims VERSION AS OF 12;
OPTIMIZE pharma_gold.claims ZORDER BY (doctor_id);`,
        trap: "Watch out: Running VACUUM RETAIN 0 HOURS removes old files needed for Time Travel!"
      },
      {
        id: "1.18",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        mins: "6 min",
        title: "Q18. PySpark Coding: Read nested JSON/arrays, flatten with explode_outer(), and deduplicate using Window functions.",
        spoken: "When Round 2 interviewers give nested API JSON with arrays like orders -> items, first I select nested fields using dot notation and unpack array items cleanly with explode_outer()—because plain explode() silently drops rows whose array is empty or null! Next, to deduplicate records keeping only the newest event per key, I define a Window partitioned by id and ordered by updated_at DESC, assign row_number(), and filter rn == 1 before dropping the helper column.",
        intuition: [
          "<strong><code>explode</code> vs <code>explode_outer</code>:</strong> <code>explode_outer</code> preserves parent rows when the array column is NULL or <code>[]</code> (like LEFT JOIN!)."
        ],
        codeLang: "python",
        code: `from pyspark.sql import Window
from pyspark.sql.functions import col, explode_outer, row_number

flat_df = (raw_df
    .withColumn("item", explode_outer("items"))
    .select("order_id", "updated_at", col("item.sku").alias("sku")))

w = Window.partitionBy("order_id", "sku").orderBy(col("updated_at").desc())
dedup_df = (flat_df
    .withColumn("rn", row_number().over(w))
    .filter("rn = 1")
    .drop("rn"))`,
        trap: "Always remember .drop('rn') after deduplicating so you don't pollute your final target schema!"
      },
      {
        id: "1.19",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        mins: "5 min",
        title: "Q19. PySpark Coding: Left Anti Join (find missing/new rows), safe ambiguous join & Delta MERGE upsert.",
        spoken: "To find rows in staging that do not exist yet in target—or reject/audit missing keys—I use a Left Anti Join, which returns left-side rows with no match on the right without pulling any right-side columns. Whenever joining two DataFrames sharing common non-key columns like updated_at, I pass join key strings directly like df1.join(df2, 'id', 'left') so Spark keeps only one id column and prevents Ambiguous Column Reference errors. And for idempotent Delta upserts, I run DeltaTable MERGE INTO matching primary keys.",
        intuition: [
          "<strong>Left Anti Join = SQL <code>NOT EXISTS</code> / <code>WHERE right.id IS NULL</code></strong> cleanly in PySpark!",
          "Joining on list string <code>['id']</code> merges the join column into 1 clean column automatically."
        ],
        codeLang: "python",
        code: `new_records = stg_df.join(target_df, on="rx_id", how="left_anti")

# Delta Lake Idempotent MERGE
from delta.tables import DeltaTable
tgt = DeltaTable.forPath(spark, "s3://refined/delta/claims")
(tgt.alias("t").merge(stg_df.alias("s"), "t.rx_id = s.rx_id")
   .whenMatchedUpdateAll()
   .whenNotMatchedInsertAll()
   .execute())`,
        trap: "What is Left Semi Join? Opposite of Anti Join—keeps only left columns where a match EXISTS on the right (like SQL IN / EXISTS)!"
      },
      {
        id: "1.20",
        round: "r1",
        tier: "p3",
        tags: [],
        mins: "3 min",
        title: "Q20. Why don't we use Hadoop MapReduce anymore? What drawbacks did Spark solve?",
        spoken: "MapReduce wrote intermediate mapper outputs to HDFS disk at every step, causing slow disk I/O bottlenecks across multi-stage pipelines. Spark uses distributed in-memory DAG execution, running 10 to 100 times faster, and replaces complex verbose Java mapper/reducer boilerplate with unified SQL and DataFrame APIs in Python, Scala, and SQL.",
        intuition: [
          "<strong>Core difference:</strong> MapReduce = Disk I/O after every step + Java-heavy; Spark = In-Memory DAG + Python/SQL DataFrames."
        ],
        codeLang: "",
        code: "",
        trap: "Spark doesn't replace HDFS/S3 storage—it replaces MapReduce as the distributed compute engine."
      },
      {
        id: "1.21",
        round: "r1",
        tier: "p3",
        tags: [],
        mins: "4 min",
        title: "Q21. What is the difference between RDD and DataFrame? When would you ever use RDDs?",
        spoken: "RDDs are Spark's low-level immutable partition collections where we specify HOW to compute transformations without schemas, skipping Catalyst and Tungsten optimizations and incurring heavy Python serialization penalties. DataFrames add named column schemas, Catalyst query optimization, and Tungsten off-heap memory, making PySpark run at native JVM/C-like speed. I only touch RDDs for raw unstructured binary/text streams with no schema; 99% of ETL runs on DataFrames.",
        intuition: [
          "<code>RDD</code> = HOW, schema-less, no Catalyst. <code>DataFrame</code> = WHAT, schema-aware, Catalyst + Tungsten."
        ],
        codeLang: "",
        code: "",
        trap: "Dataset API (compile-time typed objects) is available in Scala/Java only, not Python."
      },
      {
        id: "1.22",
        round: "r1",
        tier: "p3",
        tags: [],
        mins: "3 min",
        title: "Q22. What is the difference between a DAG and Lineage Graph in Spark?",
        spoken: "Lineage Graph belongs to RDD fault recovery—recording parent-to-child RDD derivation so Spark can recompute any lost partition if an executor dies. A DAG (Directed Acyclic Graph) is the job-level execution plan created by the DAG Scheduler grouping all transformations into Shuffle-separated Stages before sending tasks to Executors.",
        intuition: [
          "<strong>Lineage Graph:</strong> Fault tolerance across RDDs. <strong>DAG:</strong> Job execution plan broken into Stages."
        ],
        codeLang: "",
        code: "",
        trap: "Inspect DataFrame DAG plans anytime with df.explain(True)."
      }
    ]
  },
  {
    id: "python",
    week: "Topic 2 · 13 Questions",
    title: "Python Core Theory & Live Round 2 Coding",
    goal: "First nail core Python interview questions (Data Structures, Generators, Decorators, Memory), then Round 2 hands-on coding.",
    tasks: [
      {
        id: "2.1",
        round: "r1",
        tier: "p1",
        tags: ["python"],
        mins: "4 min",
        title: "Q23. Python Generators (yield vs return) & Iterators — Why are Generators critical in Data Engineering?",
        spoken: "A normal function using return builds the entire result list in memory at once and hands it back, which can crash an AWS Lambda or worker when reading a 10 million-line CSV or API stream. A Generator uses the yield keyword instead: it returns a lazy iterator that pauses execution after each yielded item, retains its local state, and produces the next record strictly on demand using next() or a for loop—keeping memory usage O(1) constant space regardless of file size. In ETL scripts I use generators to stream large log files, paginate Salesforce API responses chunk-by-chunk, and save memory.",
        intuition: [
          "<strong>Key contrast:</strong> <code>return</code> builds full list in RAM &rarr; exits forever. <code>yield</code> produces 1 item &rarr; pauses &rarr; saves 99% RAM!",
          "<strong>Bonus syntax:</strong> Generator expression uses parentheses <code>(x*x for x in range(10**7))</code> instead of list brackets <code>[]</code>."
        ],
        codeLang: "python",
        code: `# Generator streams multi-GB logs in O(1) memory:
def stream_errors(filepath):
    with open(filepath) as f:
        for line in f:
            if "ERROR" in line:
                yield line.strip()  # Pauses & yields 1 line at a time

for err in stream_errors("etl.log"):
    process(err)`,
        trap: "Can you iterate over the same Python generator object twice? No! Generators exhaust once consumed—you must re-call the generator function to re-iterate."
      },
      {
        id: "2.2",
        round: "r1",
        tier: "p1",
        tags: ["python"],
        mins: "4 min",
        title: "Q24. Explain Python Decorators, Lambda functions, map/filter & List/Dict Comprehensions.",
        spoken: "A Decorator is a higher-order wrapper function using @decorator syntax that adds cross-cutting behavior—such as retry backoff for API calls, execution timing logs, or authentication checks—around an existing function without changing its core source code. Inside it we wrap the target with *args and **kwargs and use @functools.wraps so function metadata stays intact. Meanwhile, Lambda creates quick inline single-expression functions commonly passed to sorted(key=lambda...) or map/filter, though for readable Python loops interviewers and PEP 8 prefer clean List and Dict comprehensions.",
        intuition: [
          "<strong>Real DE Decorator Use Case:</strong> Retry wrapper (`@retry(3)`) for flaky REST calls or timing ETL steps cleanly!",
          "<strong>Always use</strong> <code>@wraps(func)</code> inside custom decorators so <code>func.__name__</code> is preserved."
        ],
        codeLang: "python",
        code: `import time
from functools import wraps

def log_time(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        t0 = time.time()
        res = fn(*args, **kwargs)
        print(f"{fn.__name__} took {time.time() - t0:.2f}s")
        return res
    return wrapper

@log_time
def run_job(): ...`,
        trap: "Wait: Why do Python developers prefer List Comprehension [x*2 for x in arr if x>0] over map/filter with lambda? Readability and slightly faster C-loop execution!"
      },
      {
        id: "2.3",
        round: "r2",
        tier: "p1",
        tags: ["python"],
        mins: "4 min",
        title: "Q25. Which Python data structure do you choose (List, Tuple, Set, Dict) and what is their lookup speed?",
        spoken: "I pick based on mutability and O(1) lookup speed. A List is ordered and mutable, great for paths or sequences, but 'x in list' scans O(n) linearly. A Tuple is ordered and immutable, safe for fixed coordinates and valid as dictionary keys. A Set holds unique items with O(1) hash lookup for fast deduplication and membership checks. A Dict stores key-value pairs with O(1) hash lookup—essential in Round 2 coding for counting, grouping, and Two Sum instead of O(n^2) nested loops.",
        intuition: [
          "Never run <code>if x in my_list</code> inside a loop—convert to a <code>set</code> or <code>dict</code> for O(1) lookup!"
        ],
        codeLang: "python",
        code: `counts = {}
for rx in ["TRX", "NRX", "TRX"]:
    counts[rx] = counts.get(rx, 0) + 1  # Safe O(1) frequency count`,
        trap: "Can a List or Dict be a dictionary key? No—only hashable immutable types (int, str, tuple of immutables)."
      },
      {
        id: "2.4",
        round: "r2",
        tier: "p1",
        tags: ["python"],
        mins: "6 min",
        title: "Q26. Python Coding: Reverse an array in-place and find the Second Largest element WITHOUT sort/max/reverse.",
        spoken: "To reverse a list without built-ins, I place two pointers—left at index 0 and right at len(arr) - 1—swapping elements inward until left >= right in O(n) time and O(1) space. To find the Second Largest element without sort(), I initialize first and second to float('-inf'). Scanning each element: if x > first, I demote old first into second and update first = x; else if x > second and x != first, I update second = x—handling duplicates of the maximum cleanly.",
        intuition: [
          "<strong>Edge cases to speak out:</strong> Empty array, all duplicates <code>[20, 20, 20]</code>, negative numbers (initialize with <code>float('-inf')</code>, NOT <code>0</code>!)."
        ],
        codeLang: "python",
        code: `def reverse_arr(arr):
    l, r = 0, len(arr) - 1
    while l < r:
        arr[l], arr[r] = arr[r], arr[l]
        l += 1; r -= 1
    return arr

def second_largest(arr):
    first = second = float("-inf")
    for x in arr:
        if x > first:
            second, first = first, x
        elif first > x > second:
            second = x
    return None if second == float("-inf") else second`,
        trap: "If we forgot 'x != first', [20, 20, 8] would wrongly return 20 instead of 8!"
      },
      {
        id: "2.5",
        round: "r2",
        tier: "p1",
        tags: ["python"],
        mins: "5 min",
        title: "Q27. Python Coding: Two Sum in O(n) using HashMap & Find Missing Number in 0..N.",
        spoken: "Rather than O(n^2) nested loops checking every pair, I walk the list once with enumerate(nums) while keeping a dictionary mapping seen value to its index. For each value x, I compute needed = target - x and check if needed exists in the dict BEFORE inserting x—returning [seen[needed], i] in O(n) time. For missing number in 0..N, subtracting sum(nums) from n*(n+1)//2 finds the missing value in O(n) time and O(1) space.",
        intuition: [
          "<strong>Check BEFORE insert:</strong> Prevents using the exact same index twice when target = 6 and x = 3."
        ],
        codeLang: "python",
        code: `def two_sum(nums, target):
    seen = {}
    for i, x in enumerate(nums):
        need = target - x
        if need in seen:
            return [seen[need], i]
        seen[x] = i
    return []`,
        trap: "What if sorted input? Two Pointers reduces space from O(n) to O(1)!"
      },
      {
        id: "2.6",
        round: "r2",
        tier: "p1",
        tags: ["python"],
        mins: "5 min",
        title: "Q28. Python Coding: Remove duplicates keeping original order & Move all zeroes to the end in-place.",
        spoken: "Because set(arr) destroys ordering, I pair a seen Set for O(1) checks with an output List, appending only unseen items in O(n) time. To move zeroes to the end in-place, I keep a slow write pointer pos = 0; as a fast pointer scans right, every non-zero swaps into arr[pos] and increments pos—preserving relative non-zero order cleanly.",
        intuition: [
          "<strong>Slow/Fast Two-Pointer Move Zeroes:</strong> O(n) time, O(1) extra memory!"
        ],
        codeLang: "python",
        code: `def dedup_keep_order(arr):
    seen, out = set(), []
    for x in arr:
        if x not in seen:
            seen.add(x); out.append(x)
    return out

def move_zeroes(arr):
    pos = 0
    for i in range(len(arr)):
        if arr[i] != 0:
            arr[pos], arr[i] = arr[i], arr[pos]
            pos += 1
    return arr`,
        trap: "Alternative one-liner in Python >=3.7 preserving order: list(dict.fromkeys(arr))—great to mention AFTER writing the explicit loop!"
      },
      {
        id: "2.7",
        round: "r2",
        tier: "p1",
        tags: ["python", "v6"],
        mins: "5 min",
        title: "Q29. Python Coding: Flatten a nested Veeva / Salesforce JSON payload into a flat dict.",
        spoken: "Nested REST responses contain dictionaries inside lists inside dictionaries. I write a clean recursive helper flatten_json(obj, prefix='', out=None): initialize out = {} inside so we avoid Python's mutable default bug, recurse down dict keys appending prefix_key, iterate list indices as prefix_0, and assign primitive leaves directly into out[prefix].",
        intuition: [
          "<strong>Never write <code>out={}</code> as default arg</strong>—always set <code>out=None</code> and create <code>out = {}</code> inside!"
        ],
        codeLang: "python",
        code: `def flatten_json(obj, prefix="", out=None):
    if out is None: out = {}
    if isinstance(obj, dict):
        for k, v in obj.items():
            flatten_json(v, f"{prefix}_{k}" if prefix else str(k), out)
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            flatten_json(v, f"{prefix}_{i}", out)
    else:
        out[prefix] = obj
    return out`,
        trap: "Watch out: What if a list is empty []? Handle empty lists optionally as out[prefix] = [] if downstream needs keys preserved."
      },
      {
        id: "2.8",
        round: "r1",
        tier: "p2",
        tags: ["python"],
        mins: "4 min",
        title: "Q30. Python Theory: Explain *args & **kwargs, Shallow Copy vs Deep Copy, and 'is' vs '=='.",
        spoken: "*args packs variable positional arguments into a Tuple inside a function, while **kwargs packs named keyword arguments into a Dictionary—essential for flexible decorators and wrappers. Shallow copy (copy.copy) duplicates only the top container so nested lists still point to the same memory reference, meaning mutating an inner list affects both copies; Deep copy (copy.deepcopy) recursively clones every nested object cleanly. Finally, '==' checks value equality whereas 'is' checks exact memory identity (id(a) == id(b)), so always use 'is None', never '== None'.",
        intuition: [
          "<strong>Quick Cheat:</strong> <code>==</code> checks values; <code>is</code> checks memory pointer; <code>deepcopy()</code> clones nested dicts/lists safely."
        ],
        codeLang: "python",
        code: `import copy
a = [[1, 2], [3, 4]]
shallow = copy.copy(a)     # shallow[0].append(99) mutates a[0] too!
deep = copy.deepcopy(a)    # Completely independent clone`,
        trap: "Why does `a = 256; b = 256; a is b` return True while `1000 is 1000` can be False? Python interns small integers -5..256!"
      },
      {
        id: "2.9",
        round: "r1",
        tier: "p2",
        tags: ["python"],
        mins: "4 min",
        title: "Q31. Explain try/except/else/finally, Mutable Default Arguments & Python GIL.",
        spoken: "In Python exception handling, try runs risky I/O like S3 reads, except catches specific errors (never bare except: which hides bugs!), else runs ONLY if no exception occurred, and finally ALWAYS runs to close database connections cleanly. Also avoid mutable defaults like def f(items=[]) because default lists are evaluated once at function definition and shared across every call—use None instead. Lastly, the GIL (Global Interpreter Lock) lets only one thread execute Python bytecode at a time per process, so use threading for I/O-bound API calls and multiprocessing (or Spark) for CPU-heavy work.",
        intuition: [
          "<strong>I/O bound (REST APIs, S3):</strong> Threading / asyncio helps cleanly. <strong>CPU bound:</strong> Multiprocessing or Spark bypasses the GIL."
        ],
        codeLang: "python",
        code: `try:
    conn = connect_db()
except ConnectionError as e:
    log_error(e); raise
else:
    commit_status()   # Runs only when try succeeds
finally:
    close_safely(conn)# Always runs`,
        trap: "Why does `finally` run even if `try` executed a `return`? Because Python always guarantees `finally` cleanup before returning control!"
      },
      {
        id: "2.10",
        round: "r2",
        tier: "p2",
        tags: ["python"],
        mins: "5 min",
        title: "Q32. Python Coding: Check Anagram, Palindrome & First Non-Repeating Character in a string.",
        spoken: "For Anagram, I confirm equal length first, increment character counts in a dict for string 1, and decrement for string 2 verifying zero mismatches in O(n) time instead of O(n log n) sorting. For First Non-Repeating character, pass 1 counts character frequencies and pass 2 walks the original string returning the first char with count == 1.",
        intuition: [
          "2-pass frequency dict handles both Anagram &amp; First Unique Char in O(n) cleanly."
        ],
        codeLang: "python",
        code: `def first_unique_char(s):
    freq = {}
    for ch in s:
        freq[ch] = freq.get(ch, 0) + 1
    for i, ch in enumerate(s):
        if freq[ch] == 1:
            return i, ch
    return -1, None`,
        trap: "Ask interviewer if spaces/case should be ignored before writing Palindrome two-pointers!"
      },
      {
        id: "2.11",
        round: "r2",
        tier: "p2",
        tags: ["python", "v6"],
        mins: "5 min",
        title: "Q33. Python Coding: Aggregate totals by doctor_id from ETL records & Reverse words in a sentence.",
        spoken: "For aggregating API dict lists, I accumulate per key in a dictionary safely replacing None values via row.get('calls') or 0 in O(n) time. For reversing word order in a sentence cleanly without reversing letters, sentence.split() automatically trims extra whitespace, then two pointers swap words inward and join with spaces.",
        intuition: [
          "<code>row.get('calls') or 0</code> safely defends against <code>{'calls': None}</code> crashing integer addition!"
        ],
        codeLang: "python",
        code: `def sum_calls(rows):
    totals = {}
    for r in rows:
        doc = r.get("doctor")
        if doc:
            totals[doc] = totals.get(doc, 0) + (r.get("calls") or 0)
    return totals

def reverse_words(s):
    return " ".join(s.split()[::-1])`,
        trap: "Watch difference: s.split() collapses consecutive spaces; s.split(' ') creates empty string tokens!"
      },
      {
        id: "2.12",
        round: "r2",
        tier: "p2",
        tags: ["python"],
        mins: "5 min",
        title: "Q34. Python Coding: Detect Longest Failure Streak in logs & Merge Overlapping Time Intervals.",
        spoken: "To find the longest consecutive FAIL streak, one pass tracks current_streak and max_streak resetting to 0 on PASS. To merge overlapping job windows like [[1,3],[2,6],[8,10]], I sort intervals by start time, start my merged list with the first interval, and compare each start against merged[-1][1]: if start <= last_end I extend max end, else append a fresh interval in O(n log n) time.",
        intuition: [
          "<strong>Always sort by <code>start</code> first</strong> before checking overlap in Merge Intervals!"
        ],
        codeLang: "python",
        code: `def merge_intervals(iv):
    if not iv: return []
    iv.sort(key=lambda x: x[0])
    out = [iv[0]]
    for s, e in iv[1:]:
        if s <= out[-1][1]: out[-1][1] = max(out[-1][1], e)
        else: out.append([s, e])
    return out`,
        trap: "Remember: Check <= vs < for touching intervals like [1,4],[4,5]!"
      },
      {
        id: "2.13",
        round: "r2",
        tier: "p3",
        tags: ["python"],
        mins: "6 min",
        title: "Q35. Python DSA Bonus: Longest Substring Without Repeating Characters (Sliding Window O(n)).",
        spoken: "Brute force checks all substrings in O(n^2) or O(n^3). Using a Sliding Window with two pointers—left starting at 0 and right iterating through enumerate(s)—plus a dictionary storing each character's last seen index, whenever s[right] was already seen inside the active window (last_seen[ch] >= left), I jump left straight to last_seen[ch] + 1, update last_seen[ch] = right, and track max(best, right - left + 1) in strict O(n) time.",
        intuition: [
          "<strong>Condition <code>last_seen[ch] >= left</code> is key:</strong> Ignore stale duplicate hits sitting BEFORE our current window's <code>left</code>!"
        ],
        codeLang: "python",
        code: `def longest_unique_substr(s):
    last_seen = {}
    left = best = 0
    for right, ch in enumerate(s):
        if ch in last_seen and last_seen[ch] >= left:
            left = last_seen[ch] + 1
        last_seen[ch] = right
        best = max(best, right - left + 1)
    return best`,
        trap: "Dry run 'abba': when right=3 ('a'), left is already 2; checking last_seen['a'] >= left prevents left from sliding backward to 1!"
      }
    ]
  },
  {
    id: "sql",
    week: "Topic 3 · 14 Questions",
    title: "SQL, PostgreSQL & Amazon Redshift Interview Q&A",
    goal: "Execution order, Joins/NULL traps, CTEs/Indexes, your 70% tuning story, and all live Round 2 window queries.",
    tasks: [
      {
        id: "3.1",
        round: "r1",
        tier: "p1",
        tags: [],
        mins: "3 min",
        title: "Q36. What is the logical SQL execution order, and WHERE vs HAVING vs UNION ALL?",
        spoken: "SQL executes in the order FROM and JOIN first, then WHERE filters individual rows, GROUP BY forms groups, HAVING filters aggregated groups, SELECT (along with Window Functions) computes expressions and aliases, DISTINCT removes duplicate outputs, ORDER BY sorts, and LIMIT caps returned rows. That explains why column aliases from SELECT cannot be referenced in WHERE. Meanwhile, UNION removes duplicate rows using an expensive internal sort/distinct, whereas UNION ALL simply appends rows directly—making UNION ALL far faster whenever deduplication isn't needed.",
        intuition: [
          "<strong>Mnemonic:</strong> <strong>F-J-W-G-H-S-D-O-L</strong>. Window functions run inside the <code>SELECT</code> step (AFTER <code>WHERE</code> and <code>GROUP BY</code>!)."
        ],
        codeLang: "",
        code: "",
        trap: "Can we filter Window Functions directly inside WHERE? No! Wrap the window query inside a CTE first (or use QUALIFY in Snowflake/BigQuery/Spark SQL—not standard Postgres/Redshift!)."
      },
      {
        id: "3.2",
        round: "r1",
        tier: "p1",
        tags: [],
        mins: "4 min",
        title: "Q37. How do NULLs behave in INNER/LEFT/FULL Joins, COUNT(*), and COALESCE? (Join Count Puzzle)",
        spoken: "In SQL, NULL represents unknown, so NULL = NULL evaluates to UNKNOWN and never matches inside a join or '=' predicate. Given Table A=[1, 1, NULL] and Table B=[1, NULL]: INNER JOIN returns 2 rows (two 1s matching one 1); LEFT JOIN returns 3 rows (adds A's unmatched NULL); FULL OUTER JOIN returns 4 rows (keeps B's unmatched NULL too). Also remember COUNT(*) counts every row including NULLs, COUNT(col) ignores NULLs, and always guard denominators with NULLIF(qty, 0) plus COALESCE(val, 0).",
        intuition: [
          "<strong>Classic puzzle answer:</strong> A=[1,1,NULL], B=[1,NULL] &rarr; INNER=<strong>2</strong>, LEFT=<strong>3</strong>, FULL=<strong>4</strong>.",
          "Don't put a right-table filter inside <code>WHERE</code> on a <code>LEFT JOIN</code>—it converts it silently into an <code>INNER JOIN</code>!"
        ],
        codeLang: "sql",
        code: `SELECT COUNT(*) AS total, COUNT(email) AS non_null,
       COALESCE(amount, 0) / NULLIF(qty, 0) AS unit_price
FROM orders;`,
        trap: "Why does `WHERE status != 'INACTIVE'` skip NULL status rows too? Because NULL != 'INACTIVE' is still UNKNOWN—add `OR status IS NULL`!"
      },
      {
        id: "3.3",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q38. What is the difference between ROW_NUMBER(), RANK(), and DENSE_RANK()?",
        spoken: "All three rank rows inside windows defined by PARTITION BY and ORDER BY, differing strictly on ties. Given salaries [100, 100, 90]: ROW_NUMBER gives unique numbers 1, 2, 3 (best for deduplication keeping strictly 1 row per group); RANK gives ties the same number and skips gaps as 1, 1, 3; DENSE_RANK gives ties the same rank WITHOUT gaps as 1, 1, 2—making DENSE_RANK the exact choice for finding the 2nd or Nth highest salary per department.",
        intuition: [
          "<strong>[100, 100, 90]:</strong> <code>ROW_NUMBER</code>=1,2,3 | <code>RANK</code>=1,1,3 | <code>DENSE_RANK</code>=1,1,2."
        ],
        codeLang: "sql",
        code: `SELECT name, dept_id, salary,
  ROW_NUMBER() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS rn,
  RANK()       OVER (PARTITION BY dept_id ORDER BY salary DESC) AS rnk,
  DENSE_RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS drnk
FROM employees;`,
        trap: "Break ties cleanly in ROW_NUMBER() by adding secondary tiebreakers: ORDER BY salary DESC, updated_at DESC, emp_id DESC."
      },
      {
        id: "3.4",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "6 min",
        title: "Q39. Resume Deep Dive: How did you cut SQL / PL-SQL batch runtime by 70% on 100GB+ datasets?",
        spoken: "On our 100GB+ pharma datasets spanning 20+ tables, batch stored procedures in PostgreSQL and Redshift were taking hours and threatening BI reporting SLAs. Using EXPLAIN plans, I spotted four bottlenecks: row-by-row cursor loops instead of set-based joins, non-sargable date functions like YEAR(created_at) disabling index and zone-map pruning, full table reloads instead of incremental delta merges, and unaligned join keys forcing Redshift compute slices to broadcast data across nodes. Replacing cursors with set-based staging joins, rewriting sargable date ranges, aligning Redshift DISTKEY/SORTKEY, moving to incremental loads, and scheduling ANALYZE/VACUUM cut total execution runtime by 70%.",
        intuition: [
          "<strong>Anchor Numbers:</strong> <strong>100GB+ pharma datasets</strong>, <strong>20+ tables</strong>, <strong>70% faster execution</strong>.",
          "<strong>4 Fixes:</strong> Cursor &rarr; Set-based, Non-sargable &rarr; Range predicate, Full truncate &rarr; Incremental merge, Redshift DISTKEY/SORTKEY + ANALYZE/VACUUM."
        ],
        codeLang: "sql",
        code: `-- Non-sargable (full scan): WHERE EXTRACT(YEAR FROM call_date) = 2026
-- Sargable (uses index/Zone Maps):
WHERE call_date >= '2026-01-01' AND call_date < '2027-01-01';`,
        trap: "What does 'Sargable' mean? Search ARGument ABLE—keeping the column unwrapped on the left of '=' or '>='!"
      },
      {
        id: "3.5",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q40. Postgres B-Tree Indexes vs Redshift DISTKEY, SORTKEY, ANALYZE & VACUUM — how do they work?",
        spoken: "PostgreSQL is a row-oriented OLTP engine that speeds lookups using B-Tree indexes. Amazon Redshift is a columnar MPP warehouse with zero traditional indexes—instead, Redshift uses DISTKEY (KEY, ALL, or EVEN) to co-locate matching join keys onto the exact same compute node slice to eliminate network shuffling, and SORTKEY to store min-max Zone Maps per 1 MB block so range filters skip up to 90% of blocks. Because Redshift deletes leave tombstones and stale stats mislead the planner, we schedule ANALYZE to update table statistics and VACUUM to re-sort and reclaim deleted space.",
        intuition: [
          "<strong>3 Redshift DISTSTYLEs:</strong> <code>KEY</code> (join large tables), <code>ALL</code> (replicate tiny dimensions everywhere), <code>EVEN</code> (default round-robin)."
        ],
        codeLang: "",
        code: "",
        trap: "Why shouldn't you create 10 B-Tree indexes on a heavy Postgres staging load table? Every INSERT/UPDATE must update all 10 index trees!"
      },
      {
        id: "3.6",
        round: "r2",
        tier: "p1",
        tags: [],
        mins: "5 min",
        title: "Q41. SQL Coding: Find 2nd Highest / Top-N Salary per Department & Employees Earning More Than Their Manager.",
        spoken: "For 2nd highest salary per department cleanly handling ties, I wrap DENSE_RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) inside a CTE and filter WHERE drnk = 2. For employees earning more than their manager, since both live inside the employees table, I self-join alias e ON e.manager_id = m.emp_id and filter WHERE e.salary > m.salary.",
        intuition: [
          "Never use <code>LIMIT 1 OFFSET 1</code> per department—it breaks on ties AND can't partition easily per group!"
        ],
        codeLang: "sql",
        code: `WITH ranked AS (
  SELECT emp_id, dept_id, salary,
         DENSE_RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS drnk
  FROM employees
)
SELECT * FROM ranked WHERE drnk = 2;

-- Self-Join Manager Salary:
SELECT e.emp_name, e.salary, m.salary AS mgr_sal
FROM employees e JOIN employees m ON e.manager_id = m.emp_id
WHERE e.salary > m.salary;`,
        trap: "Self-join tip: Always verify e.manager_id = m.emp_id (never reversed!)."
      },
      {
        id: "3.7",
        round: "r2",
        tier: "p1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q42. SQL Coding: Find Duplicate Rows and Safely Deduplicate a Production Table.",
        spoken: "To inspect duplicate keys, I GROUP BY primary key and filter HAVING COUNT(*) > 1. To cleanly deduplicate keeping only the newest record, I assign ROW_NUMBER() OVER (PARTITION BY rx_id ORDER BY updated_at DESC) inside a CTE. In Redshift, instead of massive row-level deletes that leave tombstones needing VACUUM, best practice is inserting WHERE rn = 1 into a staging table and swapping cleanly; in PostgreSQL we delete via ctid WHERE rn > 1.",
        intuition: [
          "Always specify <code>ORDER BY updated_at DESC</code> so you keep the latest row, not an arbitrary stale duplicate."
        ],
        codeLang: "sql",
        code: `WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY rx_id ORDER BY updated_at DESC) AS rn
  FROM stg_claims
)
SELECT * FROM ranked WHERE rn = 1;`,
        trap: "In PostgreSQL, DELETE uses `ctid` (hidden physical row tuple ID) if no unique PK exists."
      },
      {
        id: "3.8",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "3 min",
        title: "Q43. What is the difference between DELETE, TRUNCATE, and DROP?",
        spoken: "DELETE is a DML statement that removes specific rows matching a WHERE filter row-by-row, logs every row deletion so it can be rolled back, and triggers delete triggers—making full-table DELETE slow. TRUNCATE is a DDL command that wipes all rows instantly by deallocating data pages without scanning rows or preserving WHERE filtering, and resets identity counters cleanly. DROP completely removes both the table rows AND its schema structure, constraints, and indexes from the database.",
        intuition: [
          "<strong>DML vs DDL:</strong> <code>DELETE</code> = row-by-row + <code>WHERE</code> + rollbackable. <code>TRUNCATE</code> = instant full wipe, keeps schema. <code>DROP</code> = deletes table schema itself!"
        ],
        codeLang: "",
        code: "",
        trap: "Note: In PostgreSQL and Redshift, even TRUNCATE and DROP can actually roll back IF wrapped inside an explicit BEGIN...ROLLBACK transaction!"
      },
      {
        id: "3.9",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q44. Compare CTE vs Subquery vs Temp Table vs View / Materialized View.",
        spoken: "A CTE (WITH clause) makes complex nested logic clean, modular, and readable, and supports recursive queries—existing only for that single SQL execution. A Subquery embeds logic inline, often hurting readability. A Temp Table persists physically inside temp session storage and is ideal when reusing heavy intermediate results across 4 or 5 multi-step stored procedure queries in Redshift/Postgres instead of recalculating a CTE 5 times. Finally, a standard View saves only the SQL definition (re-running every query), whereas a Materialized View physically pre-computes and stores query results for fast BI reads until refreshed.",
        intuition: [
          "<strong>When to pick Temp Table over CTE:</strong> Whenever an expensive intermediate join is referenced in 3+ downstream statements in a stored procedure!"
        ],
        codeLang: "",
        code: "",
        trap: "Watch out: Does a regular View speed up a slow SQL query? No! Only a Materialized View caches physical query results."
      },
      {
        id: "3.10",
        round: "r2",
        tier: "p2",
        tags: [],
        mins: "5 min",
        title: "Q45. SQL Coding: Month-over-Month (MoM) Growth with LAG() & Cumulative Running Total.",
        spoken: "I first aggregate daily transactions into monthly buckets inside a CTE. Then LAG(rev) OVER (ORDER BY m) pulls last month's revenue onto the current row, and dividing by NULLIF(prev_rev, 0) computes growth percentage safely without divide-by-zero failures. For running totals, I pair SUM(rev) OVER (ORDER BY m ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) so identical dates don't merge under default RANGE behavior.",
        intuition: [
          "Always specify explicit <code>ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW</code> instead of relying on default <code>RANGE</code>!"
        ],
        codeLang: "sql",
        code: `WITH mo AS (SELECT DATE_TRUNC('month', dt) AS m, SUM(amt) AS rev FROM sales GROUP BY 1)
SELECT m, rev,
  ROUND((rev - LAG(rev) OVER (ORDER BY m)) * 100.0 / NULLIF(LAG(rev) OVER (ORDER BY m), 0), 2) AS mom_pct,
  SUM(rev) OVER (ORDER BY m ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run_tot
FROM mo;`,
        trap: "Never forget NULLIF(..., 0) on MoM denominator!"
      },
      {
        id: "3.11",
        round: "r2",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q46. SQL Coding: Pivot Rows into Columns in a Single Scan (Conditional Aggregation).",
        spoken: "Whenever we need quarterly or category totals as separate columns without scanning the table multiple times with self-joins, I use Conditional Aggregation—wrapping CASE WHEN inside SUM(). In one single full table pass, Postgres/Redshift sums Q1 amounts into col_q1, Q2 into col_q2, and so on.",
        intuition: [
          "Conditional aggregation (`SUM(CASE WHEN ... THEN amt ELSE 0 END)`) works across EVERY SQL dialect cleanly!"
        ],
        codeLang: "sql",
        code: `SELECT doctor_id,
  SUM(CASE WHEN qtr = 'Q1' THEN rx_count ELSE 0 END) AS q1_rx,
  SUM(CASE WHEN qtr = 'Q2' THEN rx_count ELSE 0 END) AS q2_rx,
  SUM(CASE WHEN qtr = 'Q3' THEN rx_count ELSE 0 END) AS q3_rx
FROM quarterly_calls GROUP BY doctor_id;`,
        trap: "Use COUNT(DISTINCT CASE WHEN ... THEN id END) when counting conditional unique IDs (not SUM)."
      },
      {
        id: "3.12",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q47. Explain Amazon Redshift COPY vs UNLOAD and Redshift Spectrum.",
        spoken: "Redshift COPY loads multi-GB Parquet, CSV, or JSON files from S3 in parallel across every Redshift slice simultaneously using IAM roles—thousands of times faster than JDBC row-by-row inserts. UNLOAD performs the exact reverse, exporting Redshift query results as partitioned Parquet files back out to S3 cleanly in parallel. Finally, Redshift Spectrum lets Redshift compute run joins directly on cold historical data sitting in S3 via the Glue Catalog without paying to store cold terabytes inside Redshift SSD nodes.",
        intuition: [
          "<strong><code>COPY</code>:</strong> S3 &rarr; Redshift in parallel. <strong><code>UNLOAD</code>:</strong> Redshift &rarr; S3 Parquet. <strong>Spectrum:</strong> Query S3 cold data directly from Redshift!"
        ],
        codeLang: "sql",
        code: `UNLOAD ('SELECT * FROM rpt_sales WHERE year = 2025')
TO 's3://archive-bucket/sales_2025/'
IAM_ROLE 'arn:aws:iam::123456789012:role/RedshiftRole'
FORMAT AS PARQUET PARTITION BY (month);`,
        trap: "Use MANIFEST file flag with COPY if upstream creates new files dynamically during read!"
      },
      {
        id: "3.13",
        round: "r2",
        tier: "p3",
        tags: [],
        mins: "5 min",
        title: "Q48. SQL Coding Bonus: Find Users / Doctors with 3+ Consecutive Days of Activity (Gaps & Islands).",
        spoken: "This classic Gaps-and-Islands problem checks consecutive dates per user. First I get distinct (user_id, activity_date) so multiple transactions on one day don't skew counts. Next, I assign ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY activity_date) and subtract that row number in days from activity_date. Because consecutive days increase by 1 alongside row_number increasing by 1, the difference stays constant as a shared island_group date! Grouping by (user_id, island_group) with HAVING COUNT(*) >= 3 immediately reveals streaks.",
        intuition: [
          "<strong>Magic Trick:</strong> <code>date - row_number = constant group</code> for unbroken consecutive days!"
        ],
        codeLang: "sql",
        code: `WITH uniq AS (SELECT DISTINCT doctor_id, call_date FROM doctor_calls),
grp AS (
  SELECT doctor_id, call_date,
         call_date - (ROW_NUMBER() OVER (PARTITION BY doctor_id ORDER BY call_date))::int AS island
  FROM uniq
)
SELECT doctor_id, MIN(call_date) AS start_dt, MAX(call_date) AS end_dt, COUNT(*) AS streak
FROM grp GROUP BY doctor_id, island HAVING COUNT(*) >= 3;`,
        trap: "Don't forget SELECT DISTINCT (doctor_id, call_date) first—otherwise 3 calls on the same single date falsely look like 3 rows!"
      },
      {
        id: "3.14",
        round: "r1",
        tier: "p3",
        tags: ["v6"],
        mins: "3 min",
        title: "Q49. SQL PR Code Review Checklist: What do you look for when mentoring junior engineers?",
        spoken: "When reviewing SQL PRs from junior engineers, I verify five checks: first, sargable predicates with no functions wrapping indexed or sortkey columns in WHERE; second, replacing SELECT * with explicit column names; third, proper NULL safety via COALESCE and NULLIF on denominators; fourth, idempotent delete-insert or merge logic wrapped in transactions so reruns never duplicate data; and fifth, verifying EXPLAIN plans for unexpected cross joins or broadcast bottlenecks.",
        intuition: [
          "Matches Resume v6 leadership bullet: shows practical code-review habits immediately!"
        ],
        codeLang: "",
        code: "",
        trap: "Always check left-join filters weren't accidentally placed in WHERE!"
      },
      {
        id: "3.15",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "5 min",
        title: "Q76. v6 Grill: What Amazon Redshift cluster type, node size, Postgres engine version & WLM setup did you use for 100GB+?",
        spoken: "Amazon Redshift is a cloud-managed MPP warehouse built on a customized PostgreSQL 8.0.2 engine compatibility protocol with continuous AWS-managed engine patches—not a manual Postgres 14 cluster. For our 100GB+ pharma datasets across 20+ tables—plus historical Conformed snapshots reaching roughly 200 to 300 GB uncompressed—we ran a multi-node RA3 cluster, specifically ra3.xlplus nodes (2 to 4 nodes depending on environment, 4 vCPUs and 32 GB RAM per node with Redshift Managed Storage backed by S3). We also configured Workload Management (WLM) queues with Short Query Acceleration (SQA) so long nightly ETL stored procedures never blocked interactive Tableau executive KPI dashboards.",
        intuition: [
          "<strong>Exact Cluster Spec to Dictate:</strong> <code>ra3.xlplus</code> (2–4 nodes: 4 vCPU, 32 GB RAM/node, RMS S3 storage) — decouples compute from storage vs legacy <code>dc2.large</code>.",
          "<strong>Version answer:</strong> Managed AWS Redshift built on PG 8.0.2 client wire protocol with automated AWS releases."
        ],
        codeLang: "sql",
        code: `-- Check exact cluster version, node count & WLM queues live:
SELECT version();
SELECT COUNT(DISTINCT node) AS compute_nodes FROM stv_slices;`,
        trap: "Why pick RA3 (ra3.xlplus) over DC2 (dc2.large)? DC2 couples fixed local SSD (160 GB/node) to compute; RA3 scales S3-backed Redshift Managed Storage independently!"
      }
    ]
  }
];
