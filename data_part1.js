// Part 1: Progressive Beginner -> Core -> Heavy Coding Order (Q1-Q64)
// Topics 1-4: Spark & PySpark (24 Qs), Databricks & Unity Catalog (8 Qs), Python (15 Qs), SQL & Redshift (17 Qs) = 64 Qs
// Tiers (p1=Must-Know, p2=Core, p3=Bonus) stay on badges/filters WITHOUT scrambling learning progression!

window.PREP_MODULES_PART1 = [
  {
    id: "spark",
    week: "Topic 1 · 24 Questions (Q1–Q24)",
    title: "Spark, PySpark Architecture, Tuning & Live Coding",
    goal: "Progressive flow: What/Why Spark -> Architecture & RDD/DF -> Plans & Transforms -> Joins & Partitioning -> Skew/OOM -> Coding.",
    tasks: [
      {
        id: "1.1",
        round: "r1",
        tier: "p3",
        tags: [],
        mins: "3 min",
        title: "Q1. What is Apache Spark, and why did it replace Hadoop MapReduce?",
        spoken: "Apache Spark is an open-source distributed analytics engine built for large-scale batch and streaming data processing. Before Spark, Hadoop MapReduce wrote intermediate map outputs back to HDFS disk at every step, causing massive disk I/O bottlenecks across multi-step pipelines, and forced developers to write verbose Java boilerplate. Spark solved both issues through in-memory DAG computation—making jobs 10 to 100 times faster—alongside unified SQL, DataFrame, and high-level APIs in Python, Scala, and SQL.",
        intuition: [
          "<strong>Core difference:</strong> MapReduce = Disk I/O after every step + Java heavy; Spark = In-Memory DAG + Python/SQL DataFrames."
        ],
        codeLang: "",
        code: "",
        trap: "Does Spark replace S3 or HDFS storage? No—Spark is strictly a compute engine; storage still stays in S3 or HDFS."
      },
      {
        id: "1.2",
        round: "r1",
        tier: "p1",
        tags: [],
        mins: "3 min",
        title: "Q2. What is SparkSession, and how does it improve on older SparkContext and HiveContext?",
        spoken: "In Spark 1.x we had to initialize separate entry points—SparkContext for core RDDs, SQLContext for DataFrames, and HiveContext for Hive tables. Starting in Spark 2.0, SparkSession serves as a single unified umbrella entry point wrapping SparkContext, SQLContext, and HiveContext under one object. With one spark session we read Parquet, run Spark SQL, tune cluster configs, and still access the underlying SparkContext anytime via spark.sparkContext.",
        intuition: [
          "<strong>Key phrase:</strong> &ldquo;Single unified umbrella entry point introduced in Spark 2.0.&rdquo;"
        ],
        codeLang: "python",
        code: `spark = SparkSession.builder.appName("PharmaETL").enableHiveSupport().getOrCreate()
sc = spark.sparkContext`,
        trap: "Can two sessions isolate configs safely? Yes, spark.newSession() shares underlying SparkContext while isolating temp views."
      },
      {
        id: "1.3",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        diagram: "spark_arch",
        mins: "5 min",
        title: "Q3. How does Spark Architecture work behind the scenes when you submit a job?",
        spoken: "Whenever we submit a Spark application, the Driver program starts first inside a JVM and initializes SparkSession. Before touching any cluster compute, Spark reads our DataFrame or SQL code into an Unresolved Logical Plan and validates column and table names against the Catalog to create a Resolved Logical Plan. Next, the Catalyst Optimizer applies rule-based and cost-based optimizations—like predicate pushdown and column pruning—to pick the optimal Physical Plan. That Physical Plan becomes a DAG of stages split by shuffle boundaries, and the Cluster Manager allocates Worker Executors where parallel tasks process partitions in memory.",
        intuition: [
          "<strong>4 Catalyst Stages:</strong> Unresolved Logical &rarr; Catalog Validation &rarr; Resolved Logical &rarr; Optimized Logical &rarr; Physical Plans.",
          "<strong>Driver vs Executors:</strong> Driver plans &amp; coordinates DAG; Executors hold partitioned RAM &amp; run tasks."
        ],
        codeLang: "text",
        code: `Code (DataFrame / SQL)
  -> Unresolved Logical Plan -> Catalog Validation -> Resolved Logical Plan
  -> Catalyst Optimizer (Predicate Pushdown + Column Pruning)
  -> Physical Plan (Cost Model Winner) -> DAG -> Stages -> Tasks on Executors`,
        trap: "Does Catalyst catch misspelled column names before cluster work starts? Yes—AnalysisException fails at Catalog check before Executors run!"
      },
      {
        id: "1.4",
        round: "r1",
        tier: "p3",
        tags: [],
        mins: "4 min",
        title: "Q4. What is an RDD vs DataFrame? Why is DataFrame always preferred in modern ETL?",
        spoken: "An RDD (Resilient Distributed Dataset) is Spark's low-level immutable partition collection where we code HOW to transform raw objects without a schema—missing Catalyst and Tungsten optimizations and paying heavy JVM-to-Python serialization penalties. A DataFrame organizes data into named column schemas so Catalyst optimizes query plans and Project Tungsten runs off-heap binary codegen at native speed. I only touch RDDs for unstructured binary streams; 99% of production ETL uses DataFrames.",
        intuition: [
          "<code>RDD</code> = HOW, no schema, no Catalyst. <code>DataFrame</code> = WHAT, schema-aware, Catalyst + Tungsten."
        ],
        codeLang: "",
        code: "",
        trap: "Dataset typed API exists in Scala/Java only, not PySpark."
      },
      {
        id: "1.5",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q5. Why is Spark called Lazy? How do Lazy Evaluation, Catalyst Optimizer & Tungsten speed up jobs?",
        spoken: "Spark transformations like filter, select, and withColumn are lazy because they don't run immediately—they just append steps to a logical plan until an Action like count, show, or write executes the whole DAG. Suppose I load a wide table and put a filter on state = 'NY' at step 10 after joins. Because Spark is lazy, Catalyst inspects the entire query upfront, pushes filters down to Parquet reads (Predicate Pushdown), and prunes unused columns. Paired with Project Tungsten's off-heap binary memory and codegen, queries finish drastically faster.",
        intuition: [
          "<strong>Two instant wins:</strong> Predicate Pushdown (filter early before shuffles) + Column Pruning (skip unused columns)."
        ],
        codeLang: "python",
        code: `df = (spark.read.parquet("s3://refined/claims/")
      .select("rx_id", "amount", "state") # Column pruning
      .filter("state = 'NY'"))             # Pushed down to Parquet scan
df.write.mode("overwrite").parquet("s3://reporting/ny_claims/") # Action triggers run`,
        trap: "Name 3 Actions vs Transformations: Actions trigger execution (count, collect, write, show, take); Transformations stay lazy (filter, select, join, groupBy)."
      },
      {
        id: "1.6",
        round: "r1",
        tier: "p3",
        tags: [],
        mins: "3 min",
        title: "Q6. What is the difference between a DAG and a Lineage Graph in Spark?",
        spoken: "Both track transformations at different levels. A Lineage Graph tracks RDD parent-to-child derivations specifically for fault recovery—if a worker crashes and loses an in-memory partition, Spark recomputes that partition cleanly from parent lineage. A DAG (Directed Acyclic Graph) is the higher-level job execution roadmap built by the DAG Scheduler grouping transformations into Shuffle-separated Stages before scheduling tasks.",
        intuition: [
          "<strong>Lineage Graph:</strong> RDD fault tolerance. <strong>DAG:</strong> Job Stage execution roadmap."
        ],
        codeLang: "",
        code: "",
        trap: "Inspect DataFrame DAG plans anytime with df.explain(True)."
      },
      {
        id: "1.7",
        round: "r1",
        tier: "p1",
        tags: [],
        mins: "3 min",
        title: "Q7. What is the difference between Narrow and Wide Transformations? Give examples.",
        spoken: "In a Narrow Transformation, each input partition feeds only one output partition locally on the same executor—there is zero network shuffle and partition count stays unchanged; examples are filter, select, map, and withColumn. In a Wide Transformation, computing output requires combining keys across partitions on multiple nodes, triggering an expensive disk and network shuffle and starting a new Stage; examples are groupBy, join, distinct, orderBy, and repartition.",
        intuition: [
          "<strong>Narrow (0 Shuffle):</strong> <code>filter</code>, <code>select</code>, <code>withColumn</code>, <code>coalesce</code>. <strong>Wide (New Stage Shuffle):</strong> <code>groupBy</code>, <code>join</code>, <code>repartition</code>."
        ],
        codeLang: "",
        code: "",
        trap: "Is coalesce(shuffle=False) narrow or wide? Narrow (merges partitions locally); repartition() is always Wide!"
      },
      {
        id: "1.8",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        diagram: "jobs_stages_tasks",
        mins: "5 min",
        title: "Q8. Jobs, Stages & Tasks Math — For 2 Wide Transforms, 1 Action & 2 GB data, how many Jobs, Stages & Tasks?",
        spoken: "In Spark execution, 1 Action creates 1 Job. Each Wide Transformation requiring a shuffle splits a new Stage boundary, so N wide transformations produce N + 1 Stages. Inside each stage, Spark runs 1 parallel Task per partition. Since Spark's default block split is 128 MB, 2 GB (2048 MB) divided by 128 MB gives 16 partitions. Therefore: 1 Job, 3 Stages, and 16 parallel Tasks per stage (48 task executions total).",
        intuition: [
          "<strong>Golden Formula:</strong> Actions = Jobs (<strong>1</strong>) | Wide + 1 = Stages (2+1=<strong>3</strong>) | 2048 MB / 128 MB = <strong>16 Tasks/Stage</strong>."
        ],
        codeLang: "text",
        code: `1 Action             -> 1 Job
2 Wide Transforms    -> 3 Stages (Shuffle splits stages)
2 GB / 128 MB split  -> 16 Partitions -> 16 Tasks per Stage`,
        trap: "Why didn't narrow transforms add stages? Narrow operations stay inside existing partitions without shuffling!"
      },
      {
        id: "1.9",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "3 min",
        title: "Q9. Is inferSchema=True efficient or enforcing an explicit StructType schema? Why?",
        spoken: "Enforcing an explicit StructType schema is always faster and safer in production. With inferSchema=True on CSV or JSON files, Spark runs an extra hidden job scanning records first just to guess types—doubling read latency and risking bugs like dropping leading zeroes on IDs. With StructType, Spark reads in a single pass and cleanly isolates corrupt rows via _corrupt_record.",
        intuition: [
          "<code>inferSchema=True</code> = <strong>2 passes</strong>. Explicit <code>StructType</code> = <strong>1 pass</strong> + schema safety."
        ],
        codeLang: "python",
        code: `schema = StructType([StructField("rx_id", StringType(), False), StructField("amt", DoubleType(), True)])
df = spark.read.schema(schema).option("mode", "PERMISSIVE").csv("s3://raw/rx/")`,
        trap: "Does Parquet need explicit StructType? No—Parquet embeds exact column schema inside its footer metadata."
      },
      {
        id: "1.10",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q10. What DataFrame write modes exist, and why avoid calling withColumn() inside a loop?",
        spoken: "Four standard Spark write modes exist: overwrite, append, ignore, and errorIfExists—and in production we enable partitionOverwriteMode='dynamic' so reruns replace only the target date partitions instead of wiping the whole table. Separately, withColumn() adds/transforms columns, but calling withColumn() inside a loop 30+ times nests 30 separate Project nodes in the Catalyst plan, choking Driver planning; bundle column expressions into a single select() call instead.",
        intuition: [
          "Set <code>partitionOverwriteMode = dynamic</code> so overwrite won't wipe unrelated months in S3!"
        ],
        codeLang: "python",
        code: `spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
df.write.mode("overwrite").partitionBy("call_date").parquet("s3://refined/calls/")`,
        trap: "Without dynamic mode, mode('overwrite') deletes the ENTIRE S3 table directory!"
      },
      {
        id: "1.11",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        diagram: "part_vs_bucket",
        mins: "4 min",
        title: "Q11. What is the difference between Partitioning and Bucketing in S3 / Spark storage?",
        spoken: "Partitioning physically splits files into nested S3 folders by low-cardinality column values like year=2026/month=12, letting Spark and Athena prune folders via Partition Pruning. However, high-cardinality keys like doctor_id would spawn millions of slow tiny directories. Bucketing solves that by hashing keys into a fixed number of bucket files inside folders so repeated joins/aggregations skip shuffling.",
        intuition: [
          "<strong>Partitioning:</strong> Physical S3 folders (date/region). <strong>Bucketing:</strong> Logical hash buckets (high-cardinality join keys)."
        ],
        codeLang: "python",
        code: `df.write.partitionBy("call_date").parquet("s3://refined/calls/")
df.write.bucketBy(32, "doctor_id").sortBy("doctor_id").saveAsTable("doctors_bucketed")`,
        trap: "Note: Spark bucketBy() works with managed metastore tables via saveAsTable(), not plain path writes."
      },
      {
        id: "1.12",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q12. What is the difference between repartition() and coalesce()? Can we shrink partitions via repartition?",
        spoken: "repartition() runs a full network shuffle using hash/round-robin distribution so it can increase or decrease partitions and yield evenly sized chunks. coalesce() strictly shrinks partitions locally on existing executors without shuffling. Technically yes, you CAN reduce via repartition(), and should only if data is badly skewed and needs even redistribution; before writing Parquet to S3, coalesce() is much faster and cheaper.",
        intuition: [
          "<strong>Scale up / balance skew:</strong> <code>repartition(n)</code>. <strong>Shrink tiny S3 files cheaply:</strong> <code>coalesce(n)</code>."
        ],
        codeLang: "python",
        code: `df.coalesce(4).write.mode("overwrite").parquet("s3://refined/sales/") # Local shrink
df_even = df.repartition(16, "region_id")                             # Balanced shuffle`,
        trap: "Gotcha: df.coalesce(1).write can push low parallelism up into earlier narrow stages unless a shuffle exchange separates them!"
      },
      {
        id: "1.13",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q13. Compare cache(), persist(), and checkpoint() — When does caching actually HURT performance?",
        spoken: "cache() is shorthand for persist(StorageLevel.MEMORY_AND_DISK) on DataFrames so reused intermediates stay buffered instead of re-reading S3. persist() lets us choose storage tiers (e.g., DISK_ONLY or MEMORY_AND_DISK_SER). Unlike caching which preserves DAG lineage, checkpoint() materializes data to HDFS/S3 and cuts deep lineage chains for iterative/streaming jobs. Caching HURTS when a DataFrame runs only 1 Action, overflows RAM causing GC spikes, or masks downstream partition pruning.",
        intuition: [
          "Always call <code>unpersist()</code> once done, and <strong>never cache</strong> a single-use DataFrame!"
        ],
        codeLang: "python",
        code: `from pyspark import StorageLevel
reused_df = base_df.filter("active = 1").persist(StorageLevel.MEMORY_AND_DISK)
reused_df.unpersist()`,
        trap: "Is cache() lazy or eager? Lazy—data caches only when the first Action executes!"
      },
      {
        id: "1.14",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "3 min",
        title: "Q14. Shared Variables in Spark: Broadcast Variables vs Accumulators.",
        spoken: "Broadcast Variables distribute a small read-only lookup structure efficiently once per executor instead of copying it into every serialized task closure. Accumulators are write-only shared counters updated across executors for telemetry (like counting bad malformed input records), readable strictly back on the Driver.",
        intuition: [
          "<strong>Broadcast:</strong> Driver &rarr; Executors read-only copy. <strong>Accumulator:</strong> Executors &rarr; Driver metric counter."
        ],
        codeLang: "python",
        code: `bad_rows = spark.sparkContext.accumulator(0)
# Inside task: bad_rows.add(1)  |  On Driver: print(bad_rows.value)`,
        trap: "Why can Accumulators double-count inside Transformations? Speculative retries or DAG recomputation rerun task closures—prefer DataFrame counts for exact audit totals!"
      },
      {
        id: "1.15",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        diagram: "broadcast_vs_smj",
        mins: "4 min",
        title: "Q15. How does Broadcast Join eliminate shuffling? Broadcast Join vs Sort-Merge Join?",
        spoken: "Joining two huge tables normally forces Spark to shuffle both across the network by key. When one side is a small lookup (<10–100 MB), Broadcast Join copies that full small table to every Executor's RAM, allowing each Executor to join its local big-table partitions cleanly with ZERO big-table shuffling. When both sides are too huge for memory, Spark uses Sort-Merge Join, shuffling and sorting both inputs across executors.",
        intuition: [
          "<strong>Broadcast:</strong> Copy small Dim &rarr; <strong>0 Big Shuffle</strong>. <strong>Sort-Merge:</strong> Both tables huge &rarr; network shuffle + sort."
        ],
        codeLang: "python",
        code: `from pyspark.sql.functions import broadcast
df_joined = big_fact_df.join(broadcast(small_dim_df), "doctor_id", "left")`,
        trap: "Forcing broadcast() on a multi-GB table crashes the Driver with Driver OOM because Spark collects it onto the Driver first!"
      },
      {
        id: "1.16",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q16. Why are scalar Python UDFs slow in PySpark, and how does pandas_udf fix it?",
        spoken: "Scalar Python UDFs serialize rows out of JVM via Pickle row-by-row into Python workers and hide internals from Catalyst Optimizer. Prefer native pyspark.sql.functions running inside JVM; if custom Python libraries are truly needed, use vectorized @pandas_udf over Apache Arrow zero-copy columnar batches.",
        intuition: [
          "Priority: Native <code>pyspark.sql.functions</code> &rarr; Arrow <code>@pandas_udf</code> &rarr; Avoid scalar UDFs."
        ],
        codeLang: "python",
        code: `import pandas as pd
from pyspark.sql.functions import pandas_udf

@pandas_udf("double")
def add_bonus(s: pd.Series) -> pd.Series:
    return s * 1.10`,
        trap: "Even pandas_udf prevents Catalyst predicate pushdown inside UDF logic—keep filters outside!"
      },
      {
        id: "1.17",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q17. Spark 3 Adaptive Query Execution (AQE) — What 3 runtime optimizations happen between stages?",
        spoken: "AQE lets Spark re-optimize the Physical Plan dynamically between Shuffle stages using actual runtime statistics rather than stale compile-time estimates. Its 3 core wins: dynamically coalescing tiny shuffle partitions, switching a Sort-Merge Join to Broadcast Hash Join mid-run if filters shrink a table under threshold, and splitting skewed join partitions automatically.",
        intuition: [
          "3 AQE powers: Coalesce post-shuffle + Sort-Merge &rarr; Broadcast switch + Dynamic Skew join handling."
        ],
        codeLang: "python",
        code: `spark.conf.set("spark.sql.adaptive.enabled", "true")`,
        trap: "AQE triggers strictly at Shuffle exchange boundaries, not pure narrow pipelines."
      },
      {
        id: "1.18",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q18. Sizing Executors & CPU Cores for 1000 GB Data (And assigning 13 cores to 10 partitions?)",
        spoken: "Assigning 13 cores to 10 partitions wastes 3 cores because 1 core processes 1 partition task at a time—at most 10 run concurrently (or 5 cores finish cleanly in 2 waves for non-urgent jobs). For sizing 1000 GB at 128 MB/partition (~8,000 partitions): avoid 1-core thin or 50-core fat executors and allocate 5 CPU cores per executor (peak HDFS/S3 throughput without heavy JVM GC pauses), reserve 1 core per node for OS overhead, and give ~3–4x partition RAM + overhead.",
        intuition: [
          "<strong>13 cores / 10 partitions:</strong> <strong>3 cores sit idle</strong>. Sweet spot: <strong>5 cores/executor</strong>."
        ],
        codeLang: "text",
        code: `1000 GB / 128 MB = ~8,000 partitions
10 nodes x (16 cores, 64 GB) -> reserve 1 OS core/node = 15 usable cores
3 executors/node x 5 cores = ~29 executors (minus Driver) x 5 cores = 145 parallel slots`,
        trap: "Beyond 5 cores/executor, concurrent S3/HDFS threads contend and oversized JVM heaps hit long GC pauses."
      },
      {
        id: "1.19",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        mins: "5 min",
        title: "Q19. Fixing Data Skewness (Job Stuck at 99%) & Advanced PySpark Job Tuning.",
        spoken: "When 199 of 200 tasks finish fast and 1 task stalls at 99%, one hot key (like NULL or a massive clinic ID) overloads one partition. Fix it by filtering NULLs before joins, enabling AQE skewJoin, or applying Key Salting (appending random salt 0..N on the big side and exploding 0..N on the small side) alongside Broadcast joins, Parquet column pruning, and tuning shuffle partitions.",
        intuition: [
          "Verify Skew in Spark UI &rarr; Stage Tasks &rarr; Max Task Duration 50x higher than Median!"
        ],
        codeLang: "python",
        code: `spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
big_salted = big_df.withColumn("s_key", concat(col("key"), lit("_"), floor(rand() * 10)))`,
        trap: "Filter NULL join keys early before exploding salts!"
      },
      {
        id: "1.20",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        diagram: "oom_diagram",
        mins: "4 min",
        title: "Q20. Driver OOM vs Executor OOM — Root causes and exact fixes for each.",
        spoken: "Driver OOM crashes the coordinator JVM when huge data hits the Driver—commonly from calling collect() or toPandas() on unaggregated tables, or broadcasting a multi-GB table; fix by removing collect(), adjusting broadcast threshold, or bumping spark.driver.memory. Executor OOM crashes workers from skewed partitions, explode() blowups, excessive RAM caching, or small memoryOverhead; fix via repartition(), MEMORY_AND_DISK, AQE skew split, and raising spark.executor.memoryOverhead.",
        intuition: [
          "<strong>Driver OOM:</strong> <code>collect()</code>, <code>toPandas()</code>, huge Broadcast. <strong>Executor OOM:</strong> Skew, <code>explode()</code>, excess RAM cache."
        ],
        codeLang: "",
        code: "",
        trap: "Does df.show(20) trigger Driver OOM? Normally no—it pulls at most 20 rows."
      },
      {
        id: "1.21",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q21. Spark Structured Streaming Basics: Watermarking & trigger(availableNow=True).",
        spoken: "Structured Streaming models streams (S3 files/Kafka) as unbounded tables using micro-batches and S3 checkpoints. Watermarking (.withWatermark('event_time', '10 minutes')) tells Spark how long to wait for late events before dropping old window state cleanly. For batch-cost savings with incremental state tracking, trigger(availableNow=True) drains all backlog files cleanly and shuts workers down.",
        intuition: [
          "<code>availableNow=True</code> combines streaming checkpoint state with batch compute savings!"
        ],
        codeLang: "python",
        code: `(stream_df.withWatermark("event_time", "10 minutes")
          .groupBy(window("event_time", "5 minutes"), "doctor_id").count()
          .writeStream.trigger(availableNow=True)
          .option("checkpointLocation", "s3://chk/stream/").start("s3://refined/out/"))`,
        trap: "Omitting checkpointLocation loses exactly-once restart offset tracking!"
      },
      {
        id: "1.22",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        mins: "5 min",
        title: "Q22. PySpark Coding (Easy-Med): Read Raw CSV with Explicit Schema & Quarantine Corrupt Rows.",
        spoken: "Never let 10 bad rows kill a 3 GB batch or leak nulls downstream. Define StructType including _corrupt_record StringType in PERMISSIVE mode, cache raw once, write _corrupt_record IS NULL rows as Refined Parquet, and write _corrupt_record IS NOT NULL rows into an S3 Quarantine path.",
        intuition: [
          "Cache raw before splitting valid + bad paths so Spark doesn't parse the raw CSV twice!"
        ],
        codeLang: "python",
        code: `schema = StructType([
    StructField("rx_id", StringType(), False),
    StructField("amount", DoubleType(), True),
    StructField("_corrupt_record", StringType(), True),
])
raw = spark.read.schema(schema).option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt_record").csv("s3://raw/rx/").cache()
clean_df = raw.filter("_corrupt_record IS NULL").drop("_corrupt_record")
bad_df   = raw.filter("_corrupt_record IS NOT NULL")
clean_df.write.mode("overwrite").parquet("s3://refined/rx/")
bad_df.write.mode("append").parquet("s3://quarantine/rx/")
raw.unpersist()`,
        trap: "Always unpersist() raw after both writes finish!"
      },
      {
        id: "1.23",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        mins: "5 min",
        title: "Q23. PySpark Coding (Medium): Flatten Nested JSON (explode_outer) & Window Deduplication.",
        spoken: "Extract nested JSON structures using dot notation and unpack arrays via explode_outer()—preserving parent rows even when arrays are empty/null. Then define Window.partitionBy('id').orderBy(col('updated_at').desc()), filter row_number() == 1, and drop helper columns.",
        intuition: [
          "<code>explode_outer</code> preserves NULL/empty array rows cleanly (unlike <code>explode()</code>)."
        ],
        codeLang: "python",
        code: `from pyspark.sql import Window
from pyspark.sql.functions import col, explode_outer, row_number

flat_df = raw_df.withColumn("item", explode_outer("items")).select("order_id", "updated_at", col("item.sku").alias("sku"))
w = Window.partitionBy("order_id", "sku").orderBy(col("updated_at").desc())
dedup_df = flat_df.withColumn("rn", row_number().over(w)).filter("rn = 1").drop("rn")`,
        trap: "Drop 'rn' cleanly before writing target Parquet!"
      },
      {
        id: "1.24",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        mins: "5 min",
        title: "Q24. PySpark Coding (Med-Hard): Left Anti Join (Missing Rows) & Ambiguous Join Key Safety.",
        spoken: "Left Anti Join extracts staging rows missing from target without pulling right columns cleanly replacing SQL NOT EXISTS. Passing join columns as string/list (`df1.join(df2, ['rx_id'], 'left')`) merges shared join keys cleanly avoiding Ambiguous Column Reference crashes.",
        intuition: [
          "Left Anti = NOT EXISTS | Left Semi = EXISTS cleanly in PySpark!"
        ],
        codeLang: "python",
        code: `new_records = stg_df.join(target_df, on="rx_id", how="left_anti")`,
        trap: "Avoid `df1.id == df2.id` when both share identical column names—pass string `'id'` instead!"
      }
    ]
  },
  {
    id: "databricks",
    week: "Topic 2 · 8 Questions (Q25–Q32)",
    title: "Databricks, Delta Lake & Unity Catalog (v6 Cert Aligned)",
    goal: "Progressive Databricks mastery: Platform Architecture -> Managed vs External -> Delta ACID -> Unity Catalog -> Auto Loader & Clustering -> Workflows.",
    tasks: [
      {
        id: "2.1",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q25. What is Databricks Architecture (Control vs Data Plane), Job Compute vs All-Purpose & Photon?",
        spoken: "Databricks splits Control Plane (web UI, Notebooks, Workflows scheduler hosted on Databricks cloud) from Data Plane (Spark/EC2 compute clusters + your S3 buckets running inside YOUR private AWS VPC so raw data never leaves your account). For production Workflows we always use ephemeral Job Compute (~50%+ cheaper DBUs than interactive All-Purpose clusters) and enable Photon—Databricks' vectorized C++ SQL/DataFrame accelerator.",
        intuition: [
          "<strong>Control Plane:</strong> Databricks UI/Jobs. <strong>Data Plane:</strong> EC2 Workers + S3 (stays strictly inside YOUR AWS VPC!)."
        ],
        codeLang: "",
        code: "",
        trap: "Does Photon accelerate scalar Python UDFs? No—Photon accelerates native SQL & DataFrame C++ ops."
      },
      {
        id: "2.2",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q26. Managed Tables vs External (Unmanaged) Tables in Databricks — What happens on DROP TABLE?",
        spoken: "In a Managed Table, Databricks manages BOTH catalog metadata AND physical cloud storage data—so DROP TABLE removes metadata AND deletes underlying Parquet/Delta files cleanly. In an External Table defined via LOCATION 's3://company-refined/...', Databricks manages only metadata while data lives in your external S3 bucket—so DROP TABLE removes ONLY metadata and leaves S3 files intact.",
        intuition: [
          "<strong>Golden Rule:</strong> <code>DROP TABLE managed</code> wipes S3 files + metadata; <code>DROP TABLE external</code> keeps S3 data safe!"
        ],
        codeLang: "sql",
        code: `CREATE TABLE prod.gold.claims USING DELTA LOCATION 's3://company-refined/delta/claims/';`,
        trap: "Use External tables when external AWS Athena/Redshift tools read those same S3 directories!"
      },
      {
        id: "2.3",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q27. Delta Lake ACID Transactions (_delta_log), Time Travel & DeltaTable.merge() Upserts.",
        spoken: "Raw Parquet on S3 lacks ACID guarantees—mid-write failures leave partial corrupt folders. Delta Lake places an atomic JSON transaction log (_delta_log) alongside Parquet files in S3. Optimistic commit entries isolate readers on clean versions, enforce schemas, enable Time Travel audits via VERSION AS OF, and perform atomic SCD/upserts via Delta MERGE INTO.",
        intuition: [
          "Parquet + <code>_delta_log/</code> JSON commits = Full ACID warehouse reliability on S3!"
        ],
        codeLang: "python",
        code: `from delta.tables import DeltaTable
tgt = DeltaTable.forPath(spark, "s3://refined/delta/claims")
(tgt.alias("t").merge(stg_df.alias("s"), "t.rx_id = s.rx_id")
   .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())`,
        trap: "Readers always read the latest committed snapshot in _delta_log—zero dirty reads!"
      },
      {
        id: "2.4",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        diagram: "unity_catalog",
        mins: "5 min",
        title: "Q28. Databricks Unity Catalog: 3-Level Namespace, RBAC Governance, Lineage & External Locations.",
        spoken: "Unity Catalog provides centralized governance across workspaces using a 3-level namespace—catalog.schema.table (pharma_prod.gold.fact_calls)—replacing workspace-isolated Hive metastores. One control plane manages ANSI SQL RBAC down to row/column masking, captures automatic table/column lineage, and secures S3 buckets via IAM Storage Credentials and External Locations rather than embedding keys in cluster configs.",
        intuition: [
          "<code>catalog.schema.table</code> + <strong>Storage Credential</strong> (IAM Role) + <strong>External Location</strong> (IAM + S3 URL)."
        ],
        codeLang: "sql",
        code: `USE CATALOG pharma_prod;
SELECT doctor_id, territory FROM conformed.dim_doctor;
GRANT SELECT ON TABLE conformed.dim_doctor TO \`bi_analysts\`;`,
        trap: "Storage Credential holds the AWS IAM Role ARN; External Location binds it cleanly to an S3 path prefix!"
      },
      {
        id: "2.5",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q29. Databricks Auto Loader (cloudFiles) vs COPY INTO for S3 Incremental Ingestion.",
        spoken: "COPY INTO suits simple SQL loads over thousands of files checking file receipts. Databricks Auto Loader (spark.readStream.format('cloudFiles')) scales cleanly to millions of S3 objects via S3 Event/SQS file-notifications + RocksDB checkpoint state (zero costly S3 LIST calls!), handling incremental ingestion, schema evolution, and malformed _rescued_data isolation automatically.",
        intuition: [
          "Thousands of files &rarr; <code>COPY INTO</code> | Millions of files + Schema Evolution &rarr; <strong>Auto Loader (`cloudFiles`)</strong>!"
        ],
        codeLang: "python",
        code: `(spark.readStream.format("cloudFiles").option("cloudFiles.format", "json")
  .option("cloudFiles.schemaLocation", "s3://chk/schemas/rx/").load("s3://raw/rx/")
  .writeStream.option("checkpointLocation", "s3://chk/rx/")
  .trigger(availableNow=True).toTable("prod.bronze.rx_raw"))`,
        trap: "Auto Loader's File Notification mode replaces expensive S3 LIST API scans with SQS queues!"
      },
      {
        id: "2.6",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q30. Liquid Clustering (CLUSTER BY) vs Partitioning vs OPTIMIZE ZORDER & VACUUM Retention.",
        spoken: "Static folder partitioning plus ZORDER BY worked earlier, though changing filter keys forced full table rewrites. Modern Databricks Liquid Clustering (CLUSTER BY (territory_id, call_date)) adapts data clustering dynamically without rigid partition directories or data skew. Meanwhile VACUUM removes stale files older than 7 days (168 hours) default so active readers & Time Travel remain safe.",
        intuition: [
          "Partitioning + ZORDER &rarr; evolved into <strong>Liquid Clustering (`CLUSTER BY`)</strong>. Never set VACUUM retention to 0 hrs blindly!"
        ],
        codeLang: "sql",
        code: `ALTER TABLE prod.gold.calls CLUSTER BY (territory_id, call_date);
OPTIMIZE prod.gold.calls;`,
        trap: "Running VACUUM RETAIN 0 HOURS removes old files needed by Time Travel queries!"
      },
      {
        id: "2.7",
        round: "r1",
        tier: "p3",
        tags: ["v6"],
        mins: "4 min",
        title: "Q31. Delta Live Tables (DLT EXPECT rules) vs Standard Notebooks & PySpark Unit Testing (pytest).",
        spoken: "DLT declaratively builds Bronze/Silver/Gold pipelines with inline EXPECT data quality rules (warn/drop/fail) and automatic cluster scaling. For standard PySpark Git repos, we keep transforms pure (`df -> df`) separate from S3 read/write calls so pytest unit tests validate transformation logic locally with tiny fixture DataFrames before CI deployment.",
        intuition: [
          "<code>CONSTRAINT valid_id EXPECT (doctor_id IS NOT NULL) ON VIOLATION DROP ROW</code>!"
        ],
        codeLang: "python",
        code: `def test_clean_nulls(spark):
    inp = spark.createDataFrame([("D1", 10.0), (None, 5.0)], ["id", "amt"])
    assert clean_fn(inp).count() == 1`,
        trap: "Decouple transform functions from S3 I/O paths so CI/CD tests run in 2 seconds without cloud keys!"
      },
      {
        id: "2.8",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "5 min",
        title: "Q32. Resume v6 Migration: AWS Step Functions -> Databricks Workflows, Secret Scopes & Failure Debugging.",
        spoken: "When upstream Product Metrics moved onto Databricks, polling large datasets back into AWS Step Functions hit API limits and split observability. Migrating orchestration into Databricks Workflows unified multi-task notebooks, dbutils.widgets parameterization, Secret Scopes (no hardcoded credentials), alerts, and debugging—inspecting failed task stdout logs alongside Spark UI Stages/Executors.",
        intuition: [
          "<code>dbutils.secrets.get()</code> auto-redacts values as <code>[REDACTED]</code> in stdout logs!"
        ],
        codeLang: "",
        code: "",
        trap: "Never leak secret strings via character-by-character prints in notebook debugging!"
      }
    ]
  },
  {
    id: "python",
    week: "Topic 3 · 15 Questions (Q33–Q47)",
    title: "Python Core Fundamentals -> Coding Easy to Hard",
    goal: "Strictly ordered: List/Tuple/Set/Dict Basics -> Memory/OOPS/Generators/Decorators -> Easy Arrays/Strings -> Medium HashMaps/JSON/APIs -> Sliding Window.",
    tasks: [
      {
        id: "3.1",
        round: "r2",
        tier: "p1",
        tags: ["python"],
        mins: "4 min",
        title: "Q33. [Basics] Python List vs Tuple vs Set vs Dict — Lookup Speed (O(1) vs O(n)) & Use Cases.",
        spoken: "Let's start with Python's four core containers. A List is ordered and mutable, great for sequential file lists, though 'x in list' scans O(n) linearly. A Tuple is ordered and immutable, safe for coordinates or dict keys. A Set stores unique hash values giving O(1) lookup for fast deduplication. A Dict maps key-value pairs with O(1) hash lookup—essential for counting frequencies, grouping records, and solving coding questions without O(n^2) loops.",
        intuition: [
          "Never run <code>if x in my_list</code> inside loops—convert to a <code>set</code> or <code>dict</code> first for O(1) speed!"
        ],
        codeLang: "python",
        code: `paths = ["a.csv", "b.csv"]     # List: ordered, O(n) search
coord = (28.61, 77.20)         # Tuple: immutable key-safe
seen = {101, 102}              # Set: unique, O(1) lookup
counts = {}; counts["TRX"] = counts.get("TRX", 0) + 1  # Dict: O(1) key-value`,
        trap: "Can a List or Set be a dictionary key? No—keys must be immutable/hashable (int, str, tuple)."
      },
      {
        id: "3.2",
        round: "r1",
        tier: "p2",
        tags: ["python"],
        mins: "4 min",
        title: "Q34. [Memory & Args] Explain *args & **kwargs, Shallow vs Deep Copy, and 'is' vs '=='.",
        spoken: "*args packs variable positional args into a Tuple; **kwargs packs keyword args into a Dict. Shallow copy (copy.copy) duplicates only the top container so nested lists still share memory pointers; Deep copy (copy.deepcopy) recursively clones all nested structures. Meanwhile, '==' compares value equality whereas 'is' compares memory identity—always write 'if x is None', never '== None'.",
        intuition: [
          "<code>==</code> checks values; <code>is</code> checks same object reference in RAM."
        ],
        codeLang: "python",
        code: `import copy
a = [[1, 2], [3, 4]]
shallow = copy.copy(a)     # inner list shared!
deep = copy.deepcopy(a)    # full clone`,
        trap: "Integers -5..256 are interned by CPython, so never use `is` for integer comparison!"
      },
      {
        id: "3.3",
        round: "r1",
        tier: "p2",
        tags: ["python"],
        mins: "4 min",
        title: "Q35. [OOPS] Python Class, __init__, self, Inheritance & Base Extractor Pattern in ETL.",
        spoken: "In ETL pipelines, OOP avoids copy-pasting connector code across sources. A class encapsulates connection state via __init__ and self, while a shared BaseExtractor defines common retry/logging behavior that child classes like S3Extractor or VeevaExtractor inherit cleanly using super() and override run().",
        intuition: [
          "Keep OOP grounded in DE: <code>BaseExtractor</code> &rarr; child API/S3 extractors."
        ],
        codeLang: "python",
        code: `class BaseExtractor:
    def __init__(self, src): self.src = src
    def run(self): raise NotImplementedError

class VeevaExtractor(BaseExtractor):
    def run(self): return f"Pulling {self.src}"`,
        trap: "What is `self`? Reference pointing to the active class instance!"
      },
      {
        id: "3.4",
        round: "r1",
        tier: "p2",
        tags: ["python"],
        mins: "4 min",
        title: "Q36. [Errors & Concurrency] try/except/else/finally, Mutable Defaults Bug & Python GIL.",
        spoken: "Inside try/except/else/finally: else executes ONLY if no error occurred, while finally ALWAYS runs to close database connections cleanly. Never define def f(a=[]) because default lists evaluate once at function compile time and leak across calls—use None. Lastly, CPython's GIL permits one bytecode thread at a time per process, so use threading for I/O-bound REST calls and multiprocessing/Spark for CPU work.",
        intuition: [
          "I/O wait &rarr; Threading | CPU compute &rarr; Multiprocessing / Spark!"
        ],
        codeLang: "python",
        code: `try: conn = connect()
except IOError as e: log(e); raise
else: commit()
finally: conn.close()`,
        trap: "Does finally run even if try hit return? Yes—always!"
      },
      {
        id: "3.5",
        round: "r1",
        tier: "p1",
        tags: ["python"],
        mins: "4 min",
        title: "Q37. [Memory Efficiency] Python Generators (yield vs return) & Lazy Iterators in Data Pipelines.",
        spoken: "A regular function using return constructs the full output list in RAM before returning—crashing workers on 10M+ log lines. A Generator swaps return for yield: it returns a lazy iterator pausing after each value, holding local state, and emitting items one-by-one on demand in O(1) constant memory—ideal for streaming large CSVs or paginating REST responses.",
        intuition: [
          "<code>return</code> = whole list in RAM | <code>yield</code> = pause &amp; stream item-by-item in O(1) space!"
        ],
        codeLang: "python",
        code: `def stream_errors(filepath):
    with open(filepath) as f:
        for line in f:
            if "ERROR" in line: yield line.strip()`,
        trap: "Generators exhaust after 1 full iteration—re-invoke the function to iterate again."
      },
      {
        id: "3.6",
        round: "r1",
        tier: "p1",
        tags: ["python"],
        mins: "4 min",
        title: "Q38. [Functions] Python Decorators (@wraps), Lambda, map/filter & Comprehensions.",
        spoken: "A Decorator wraps a function via @decorator syntax adding logging, timing, or retry backoff cleanly without modifying inner source code, wrapping parameters via *args/**kwargs and @functools.wraps. Lambda builds quick single-line sort keys (key=lambda...), while Pythonic ETL favors clean List/Dict comprehensions over map/filter.",
        intuition: [
          "Always use <code>@wraps(fn)</code> inside custom decorators so function metadata stays intact."
        ],
        codeLang: "python",
        code: `from functools import wraps
import time

def log_time(fn):
    @wraps(fn)
    def wrap(*args, **kwargs):
        t0 = time.time(); res = fn(*args, **kwargs)
        print(f"{fn.__name__}: {time.time()-t0:.2f}s")
        return res
    return wrap`,
        trap: "List comprehension `[x*2 for x in nums if x>0]` beats verbose map+filter+lambda!"
      },
      {
        id: "3.7",
        round: "r2",
        tier: "p1",
        tags: ["python"],
        mins: "6 min",
        title: "Q39. [Coding Easy 1] Reverse an Array In-Place & Find Second Largest WITHOUT sort/max/reverse.",
        spoken: "To reverse in-place without built-ins, run left=0 and right=len(arr)-1 inward swapping elements in O(n) time and O(1) space. For Second Largest, initialize first = second = float('-inf'): on x > first demote old first to second and set first = x; on first > x > second update second = x.",
        intuition: [
          "Start at <code>float('-inf')</code> for negative values &amp; guard duplicate maxes with <code>x != first</code>!"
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
        if x > first: second, first = first, x
        elif first > x > second: second = x
    return None if second == float("-inf") else second`,
        trap: "Without x != first, [20, 20, 8] wrongly picks 20!"
      },
      {
        id: "3.8",
        round: "r2",
        tier: "p1",
        tags: ["python"],
        mins: "5 min",
        title: "Q40. [Coding Easy 2] Remove Duplicates Preserving Order & Move Zeroes to End In-Place.",
        spoken: "Pair a seen Set for O(1) lookup with a result List appending unseen items in O(n). To move zeroes cleanly in-place, track slow write pointer pos=0 and swap whenever the fast pointer hits a non-zero element.",
        intuition: [
          "Two pointers move all zeroes in O(n) time and O(1) space."
        ],
        codeLang: "python",
        code: `def dedup_keep_order(arr):
    seen, out = set(), []
    for x in arr:
        if x not in seen: seen.add(x); out.append(x)
    return out

def move_zeroes(arr):
    pos = 0
    for i in range(len(arr)):
        if arr[i] != 0:
            arr[pos], arr[i] = arr[i], arr[pos]
            pos += 1
    return arr`,
        trap: "Mention Python >=3.7 `list(dict.fromkeys(arr))` AFTER writing the explicit loop!"
      },
      {
        id: "3.9",
        round: "r2",
        tier: "p2",
        tags: ["python"],
        mins: "5 min",
        title: "Q41. [Coding Easy 3] Check Anagram, Palindrome & First Non-Repeating Character.",
        spoken: "For Anagram, confirm lengths match, increment character counts in a dict for s1, and decrement for s2 returning False on deficit in O(n). For First Unique char, pass 1 fills counts and pass 2 walks input order returning first char with count == 1.",
        intuition: [
          "Pass 2 walks input string left-to-right preserving exact first appearance!"
        ],
        codeLang: "python",
        code: `def first_unique_char(s):
    freq = {}
    for ch in s: freq[ch] = freq.get(ch, 0) + 1
    for i, ch in enumerate(s):
        if freq[ch] == 1: return i, ch
    return -1, None`,
        trap: "Clarify case/space normalization rules with interviewer first."
      },
      {
        id: "3.10",
        round: "r2",
        tier: "p2",
        tags: ["python", "v6"],
        mins: "5 min",
        title: "Q42. [Coding Easy 4] Aggregate Totals by doctor_id from ETL Dicts & Reverse Sentence Words.",
        spoken: "Walk ETL records once using totals[k] = totals.get(k, 0) + (row.get('calls') or 0) safely handling None values in O(n). For reversing word order cleanly, sentence.split() handles multi-spaces before reversing token order.",
        intuition: [
          "<code>row.get('calls') or 0</code> defends cleanly against <code>None</code> additions!"
        ],
        codeLang: "python",
        code: `def sum_calls(rows):
    totals = {}
    for r in rows:
        doc = r.get("doctor")
        if doc: totals[doc] = totals.get(doc, 0) + (r.get("calls") or 0)
    return totals

def reverse_words(s):
    return " ".join(s.split()[::-1])`,
        trap: "Use split() without arg so multi-spaces collapse properly!"
      },
      {
        id: "3.11",
        round: "r2",
        tier: "p1",
        tags: ["python"],
        mins: "5 min",
        title: "Q43. [Coding Medium 1] Two Sum in O(n) using HashMap & Missing Number in 0..N.",
        spoken: "Rather than O(n^2) loops, walk enumerate(nums) with a value->index dict. For each x, check whether needed = target - x exists in seen BEFORE storing x—returning [seen[needed], i] in O(n) time. For missing number, return n*(n+1)//2 - sum(nums).",
        intuition: [
          "Check BEFORE insert so target = 6 never pairs index 0 (3) with itself!"
        ],
        codeLang: "python",
        code: `def two_sum(nums, target):
    seen = {}
    for i, x in enumerate(nums):
        need = target - x
        if need in seen: return [seen[need], i]
        seen[x] = i
    return []`,
        trap: "If sorted array input, Two Pointers drops memory from O(n) to O(1)!"
      },
      {
        id: "3.12",
        round: "r2",
        tier: "p1",
        tags: ["python", "v6"],
        mins: "5 min",
        title: "Q44. [Coding Medium 2] Recursively Flatten a Nested Veeva / Salesforce JSON Payload.",
        spoken: "Write recursive flatten_json(obj, prefix='', out=None) initializing out = {} inside (never in signature!), recursing down dicts adding prefix_key, walking list indices cleanly, and storing leaf primitives into out[prefix].",
        intuition: [
          "Avoid Python's mutable default `out={}` trap via `out=None`!"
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
        trap: "Handle empty lists [] explicitly if target schema demands keys retained."
      },
      {
        id: "3.13",
        round: "r2",
        tier: "p2",
        tags: ["python", "v6"],
        mins: "5 min",
        title: "Q45. [Coding Medium 3] Paginate REST API Records with Exponential Backoff Retries.",
        spoken: "Wrap requests.get(url, timeout=10) inside a retry loop checking HTTP 429/5xx with time.sleep(2 ** attempt) exponential backoff, loop while nextPageUrl exists, and yield records lazily via yield from to hold constant memory.",
        intuition: [
          "Always include <code>timeout=10</code> so hung sockets never stall an entire Glue/Lambda job!"
        ],
        codeLang: "python",
        code: `import time, requests

def fetch_pages(url):
    while url:
        for attempt in range(3):
            resp = requests.get(url, timeout=10)
            if resp.status_code == 200: break
            time.sleep(2 ** attempt)
        resp.raise_for_status()
        data = resp.json()
        yield from data.get("records", [])
        url = data.get("nextPageUrl")`,
        trap: "Call resp.raise_for_status() after retries so 401/403 auth errors fail fast instead of looping!"
      },
      {
        id: "3.14",
        round: "r2",
        tier: "p2",
        tags: ["python"],
        mins: "5 min",
        title: "Q46. [Coding Med-Hard 4] Longest Consecutive Failure Streak & Merge Overlapping Intervals.",
        spoken: "Track current_streak and max_streak resetting on PASS in O(n) for failure streaks. For Merge Intervals [[1,3],[2,6],[8,10]], sort by start time first, compare start <= merged[-1][1] updating max end, else append a new interval in O(n log n).",
        intuition: [
          "Sorting by interval start first makes single-pass merge straightforward!"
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
        trap: "Check <= vs < on touching edges like [1,4],[4,5]!"
      },
      {
        id: "3.15",
        round: "r2",
        tier: "p3",
        tags: ["python"],
        mins: "5 min",
        title: "Q47. [DSA Advanced 5] Longest Substring Without Repeating Characters (Sliding Window O(n)).",
        spoken: "Maintain a two-pointer window [left..right] + last_seen index dict. Whenever ch already appeared inside our active window (last_seen[ch] >= left), advance left straight to last_seen[ch] + 1, update last_seen[ch] = right, and update max length in strict O(n) time.",
        intuition: [
          "Check <code>last_seen[ch] >= left</code> so stale hits BEFORE left never shift left backward!"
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
        trap: "Dry run 'abba' carefully to prove `>= left` safety!"
      }
    ]
  },
  {
    id: "sql",
    week: "Topic 4 · 17 Questions (Q48–Q64)",
    title: "SQL Fundamentals -> Joins/Windows -> Live Coding -> Redshift Tuning",
    goal: "Progressive flow: Execution Order & Keys -> Joins & NULL traps -> CTEs & Window Functions -> Live Coding -> Redshift Internals & 70% Tuning.",
    tasks: [
      {
        id: "4.1",
        round: "r1",
        tier: "p1",
        tags: [],
        mins: "3 min",
        title: "Q48. [SQL Basics] Logical SQL Execution Order & WHERE vs HAVING vs UNION ALL.",
        spoken: "SQL runs FROM/JOIN first, WHERE filters individual rows, GROUP BY forms groups, HAVING filters aggregated groups, SELECT (and Window Functions) computes aliases, DISTINCT deduplicates, ORDER BY sorts, and LIMIT caps output—explaining why SELECT aliases fail inside WHERE. Meanwhile, UNION performs a heavy distinct sort while UNION ALL appends directly far faster.",
        intuition: [
          "<strong>F-J-W-G-H-S-D-O-L</strong>. Filter early in <code>WHERE</code> before <code>GROUP BY</code>!"
        ],
        codeLang: "",
        code: "",
        trap: "Wrap window functions inside a CTE before filtering with WHERE (Postgres/Redshift lack QUALIFY)."
      },
      {
        id: "4.2",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q49. [Keys & ACID] Explain Primary vs Unique vs Foreign Keys, Constraints & Database ACID.",
        spoken: "Primary Key uniquely identifies each non-null row (max 1/table); Unique Key enforces uniqueness allowing NULLs; Foreign Key ensures child-to-parent referential integrity. Transactions uphold ACID: Atomicity (all-or-nothing), Consistency (valid schema rules), Isolation (no dirty reads), Durability (persisted after commit).",
        intuition: [
          "Important Redshift detail: Redshift PK/FK constraints are planner hints only—they are NOT enforced on load, so ETL dedup is essential!"
        ],
        codeLang: "",
        code: "",
        trap: "Remember Redshift doesn't enforce uniqueness on PK/Unique constraints!"
      },
      {
        id: "4.3",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "3 min",
        title: "Q50. [Commands] What is the difference between DELETE, TRUNCATE, and DROP?",
        spoken: "DELETE removes matching WHERE rows row-by-row with transaction logging (slowest, rollbackable DML). TRUNCATE instantaneously wipes all rows by freeing pages without WHERE support while keeping schema (DDL). DROP deletes both table data AND its schema definition.",
        intuition: [
          "<code>DELETE</code> (WHERE) vs <code>TRUNCATE</code> (instant wipe, keeps table) vs <code>DROP</code> (deletes table)."
        ],
        codeLang: "",
        code: "",
        trap: "In PostgreSQL and Redshift, even TRUNCATE and DROP can roll back inside explicit BEGIN...ROLLBACK blocks!"
      },
      {
        id: "4.4",
        round: "r1",
        tier: "p1",
        tags: [],
        mins: "4 min",
        title: "Q51. [Joins & NULLs] How do NULLs behave in INNER/LEFT/FULL Joins, COUNT(*) & COALESCE?",
        spoken: "NULL means unknown, so NULL never equals NULL in a join. Given Table A=[1, 1, NULL] and B=[1, NULL]: INNER JOIN returns 2 rows; LEFT JOIN returns 3 rows; FULL OUTER JOIN returns 4 rows. Similarly, COUNT(*) counts NULL rows while COUNT(col) ignores NULLs, and NULLIF(qty, 0) avoids divide-by-zero alongside COALESCE(val, 0).",
        intuition: [
          "<strong>A=[1,1,NULL], B=[1,NULL]:</strong> INNER=<strong>2</strong>, LEFT=<strong>3</strong>, FULL=<strong>4</strong>."
        ],
        codeLang: "sql",
        code: `SELECT COUNT(*) AS total, COUNT(email) AS non_null,
       COALESCE(amount, 0) / NULLIF(qty, 0) AS unit_price
FROM orders;`,
        trap: "Putting right-table WHERE filters onto a LEFT JOIN silently turns it into an INNER JOIN!"
      },
      {
        id: "4.5",
        round: "r1",
        tier: "p1",
        tags: [],
        mins: "4 min",
        title: "Q52. [NULL Trap] Why does NOT IN fail silently with NULLs, vs NOT EXISTS / LEFT JOIN?",
        spoken: "If `WHERE id NOT IN (SELECT id FROM excluded)` sees even ONE NULL inside excluded, `x != NULL` evaluates to UNKNOWN across SQL 3-valued logic and returns ZERO rows silently! Always prefer `NOT EXISTS` or `LEFT JOIN ... WHERE right.id IS NULL`, which handle NULLs cleanly and optimize better.",
        intuition: [
          "Never trust <code>NOT IN (subquery)</code> unless strictly guaranteed <code>NOT NULL</code>—default to <code>NOT EXISTS</code>!"
        ],
        codeLang: "sql",
        code: `SELECT d.doctor_id FROM doctors d
WHERE NOT EXISTS (SELECT 1 FROM excluded e WHERE e.doctor_id = d.doctor_id);`,
        trap: "SQL 3-valued logic: TRUE AND UNKNOWN = UNKNOWN, so WHERE rejects every single row!"
      },
      {
        id: "4.6",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q53. [Structuring SQL] Compare CTE vs Subquery vs Temp Table vs View / Materialized View.",
        spoken: "A CTE (WITH) structures single-query steps cleanly and allows recursion. Subqueries embed inline. A Temp Table stores session results physically—ideal in Redshift/Postgres stored procedures when reusing heavy intermediate tables across 3+ statements instead of recomputing a CTE repeatedly. Standard Views rerun stored SQL each call, whereas Materialized Views cache precomputed query outputs for fast BI dashboards.",
        intuition: [
          "Pick Temp Tables inside multi-step stored procedures whenever heavy joins feed multiple downstream targets!"
        ],
        codeLang: "",
        code: "",
        trap: "Regular Views do NOT cache data—only Materialized Views persist results!"
      },
      {
        id: "4.7",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q54. [Window Basics] Explain ROW_NUMBER(), RANK(), and DENSE_RANK() with Tie Scores [100, 100, 90].",
        spoken: "Over identical window scores [100, 100, 90]: ROW_NUMBER gives unique numbers 1, 2, 3 (ideal for strict 1-row-per-key deduplication); RANK assigns ties equal rank with gaps 1, 1, 3; DENSE_RANK assigns ties equal rank WITHOUT gaps 1, 1, 2—making DENSE_RANK right for finding 2nd/Nth highest salaries per department.",
        intuition: [
          "<strong>[100, 100, 90]:</strong> <code>ROW_NUMBER</code>=1,2,3 | <code>RANK</code>=1,1,3 | <code>DENSE_RANK</code>=1,1,2."
        ],
        codeLang: "sql",
        code: `SELECT name, dept_id, salary,
  ROW_NUMBER() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS rn,
  RANK()       OVER (PARTITION BY dept_id ORDER BY salary DESC) AS rnk,
  DENSE_RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS drnk
FROM employees;`,
        trap: "Add tie-breaker columns like updated_at DESC inside ORDER BY for deterministic ROW_NUMBER()!"
      },
      {
        id: "4.8",
        round: "r2",
        tier: "p1",
        tags: [],
        mins: "5 min",
        title: "Q55. [SQL Coding 1] Find Employees > Manager Salary (Self-Join) & 2nd Highest / Top-N per Dept.",
        spoken: "For manager comparison, self-join employees e JOIN employees m ON e.manager_id = m.emp_id WHERE e.salary > m.salary. For 2nd highest salary per dept cleanly handling ties, put DENSE_RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) inside a CTE and filter WHERE drnk = 2.",
        intuition: [
          "Always check self-join direction: <code>e.manager_id = m.emp_id</code>!"
        ],
        codeLang: "sql",
        code: `SELECT e.emp_name, e.salary, m.salary AS mgr_sal
FROM employees e JOIN employees m ON e.manager_id = m.emp_id WHERE e.salary > m.salary;

WITH ranked AS (
  SELECT emp_id, dept_id, salary, DENSE_RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS drnk
  FROM employees
)
SELECT * FROM ranked WHERE drnk = 2;`,
        trap: "LIMIT 1 OFFSET 1 fails per group and breaks on ties—always use DENSE_RANK!"
      },
      {
        id: "4.9",
        round: "r2",
        tier: "p1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q56. [SQL Coding 2] Find Duplicate Keys & Safely Deduplicate a Production Table.",
        spoken: "Detect duplicate keys with GROUP BY rx_id HAVING COUNT(*) > 1. Deduplicate safely using ROW_NUMBER() OVER (PARTITION BY rx_id ORDER BY updated_at DESC) in a CTE: in Redshift insert WHERE rn = 1 into staging and table-swap (preventing delete tombstones), or in Postgres delete via ctid WHERE rn > 1.",
        intuition: [
          "Specify <code>ORDER BY updated_at DESC</code> so you preserve the newest record!"
        ],
        codeLang: "sql",
        code: `WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY rx_id ORDER BY updated_at DESC) AS rn FROM stg_claims
)
SELECT * FROM ranked WHERE rn = 1;`,
        trap: "In PostgreSQL tables lacking a unique PK column, delete rows using hidden physical tuple `ctid`."
      },
      {
        id: "4.10",
        round: "r2",
        tier: "p2",
        tags: [],
        mins: "5 min",
        title: "Q57. [SQL Coding 3] Month-over-Month Growth (LAG) & Running Total (ROWS vs RANGE).",
        spoken: "Aggregate monthly totals in a CTE, pull last month's value via LAG(rev) OVER (ORDER BY m), divide safely with NULLIF(prev_rev, 0), and build running sums using explicit ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW so tied dates don't collapse under default RANGE.",
        intuition: [
          "Guard denominators with <code>NULLIF(..., 0)</code> and always specify explicit <code>ROWS BETWEEN</code>!"
        ],
        codeLang: "sql",
        code: `WITH mo AS (SELECT DATE_TRUNC('month', dt) AS m, SUM(amt) AS rev FROM sales GROUP BY 1)
SELECT m, rev,
  ROUND((rev - LAG(rev) OVER (ORDER BY m)) * 100.0 / NULLIF(LAG(rev) OVER (ORDER BY m), 0), 2) AS mom_pct,
  SUM(rev) OVER (ORDER BY m ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run_tot
FROM mo;`,
        trap: "LAST_VALUE() needs `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING` or it stops at CURRENT ROW!"
      },
      {
        id: "4.11",
        round: "r2",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q58. [SQL Coding 4] Pivot Rows into Columns in Single Table Scan (Conditional Aggregation).",
        spoken: "Wrap CASE WHEN directly inside SUM() across Q1..Q4 categories to pivot rows into summary columns in one single table scan cleanly across Postgres, Redshift, and Spark SQL.",
        intuition: [
          "Use <code>COUNT(DISTINCT CASE WHEN ... THEN id END)</code> for conditional unique IDs!"
        ],
        codeLang: "sql",
        code: `SELECT doctor_id,
  SUM(CASE WHEN qtr = 'Q1' THEN rx_count ELSE 0 END) AS q1_rx,
  SUM(CASE WHEN qtr = 'Q2' THEN rx_count ELSE 0 END) AS q2_rx
FROM quarterly_calls GROUP BY doctor_id;`,
        trap: "Avoid non-standard dialect-specific PIVOT syntax in interviews—Conditional Aggregation works everywhere!"
      },
      {
        id: "4.12",
        round: "r2",
        tier: "p3",
        tags: [],
        mins: "5 min",
        title: "Q59. [SQL Coding 5] Find Doctors / Users with 3+ Consecutive Activity Days (Gaps & Islands).",
        spoken: "Take SELECT DISTINCT (doctor_id, call_date) first, generate ROW_NUMBER() OVER (PARTITION BY doctor_id ORDER BY call_date), and subtract that integer sequence from call_date—unbroken consecutive days share an identical constant group date. Filter HAVING COUNT(*) >= 3.",
        intuition: [
          "<code>date - row_number = constant group key</code> for unbroken daily streaks!"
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
        trap: "Without SELECT DISTINCT first, 3 calls on the exact same date falsely count as a 3-day streak!"
      },
      {
        id: "4.13",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q60. [Redshift Internals] Postgres B-Tree Indexes vs Redshift DISTKEY, SORTKEY, ANALYZE & VACUUM.",
        spoken: "PostgreSQL OLTP accelerates lookups using B-Tree indexes. Columnar Redshift MPP omits indexes entirely and relies on DISTKEY (KEY, ALL, EVEN) to co-locate join rows onto matching compute slices without shuffling, and SORTKEY min-max 1 MB Zone Maps skipping up to 90% of disk blocks on date filters, refreshed via ANALYZE and VACUUM.",
        intuition: [
          "<code>KEY</code> = match big joins | <code>ALL</code> = replicate small dims | <code>EVEN</code> = round-robin."
        ],
        codeLang: "",
        code: "",
        trap: "Too many B-Tree indexes on a heavy Postgres ETL staging table degrades bulk INSERT throughput!"
      },
      {
        id: "4.14",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q61. [Redshift Data Movement] Explain Redshift COPY vs UNLOAD and Redshift Spectrum.",
        spoken: "Redshift COPY loads parallel S3 Parquet/CSV slices rapidly using IAM roles; UNLOAD writes Redshift query outputs back as partitioned S3 Parquet files; Redshift Spectrum joins directly against cold S3 data via Glue Catalog without loading terabytes into Redshift storage.",
        intuition: [
          "<code>COPY</code>: S3 &rarr; Redshift | <code>UNLOAD</code>: Redshift &rarr; S3 Parquet | <code>Spectrum</code>: Query cold S3 in-place."
        ],
        codeLang: "sql",
        code: `UNLOAD ('SELECT * FROM rpt_sales WHERE year = 2025')
TO 's3://archive-bucket/sales_2025/'
IAM_ROLE 'arn:aws:iam::123456789012:role/RedshiftRole' FORMAT AS PARQUET PARTITION BY (month);`,
        trap: "Use MANIFEST files during COPY when files change concurrently inside prefixes!"
      },
      {
        id: "4.15",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "5 min",
        title: "Q62. [v6 Cluster Specs] Redshift RA3 Node Type, Postgres 8.0.2 Protocol & WLM / SQA Configuration.",
        spoken: "AWS Redshift runs managed MPP compute atop PostgreSQL 8.0.2 protocol with continuous AWS engine patches. For 100GB+ across 20+ tables (~200–300 GB uncompressed history), we ran multi-node RA3 clusters (ra3.xlplus: 2–4 nodes, 4 vCPU, 32 GB RAM/node backed by S3 Managed Storage vs legacy fixed-SSD dc2.large), separating ETL vs Tableau WLM queues with Short Query Acceleration (SQA).",
        intuition: [
          "<code>ra3.xlplus</code> decouples compute from S3 storage; <strong>WLM + SQA</strong> shields BI latency during heavy ETL!"
        ],
        codeLang: "sql",
        code: `SELECT version();
SELECT COUNT(DISTINCT node) AS compute_nodes FROM stv_slices;`,
        trap: "DC2 couples fixed 160GB local SSD per node; RA3 scales Managed Storage on S3 cleanly!"
      },
      {
        id: "4.16",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "6 min",
        title: "Q63. [v6 Tuning Proof] How did you cut SQL / PL-SQL batch runtime by 70% on 100GB+ Datasets?",
        spoken: "On 100GB+ pharma datasets across 20+ tables at TCS, EXPLAIN and Redshift SVL_QUERY_REPORT exposed cursor loops, non-sargable YEAR(date) filters killing sortkey pruning, full truncates, and misaligned DISTKEY broadcasts. Converting cursors into set-based staging joins, rewriting sargable range dates, aligning DISTKEY/SORTKEY, switching to incremental merges, and scheduling ANALYZE/VACUUM cut runtime by 70%.",
        intuition: [
          "Anchor: <strong>100GB+ datasets, 20+ tables, 70% faster execution</strong>."
        ],
        codeLang: "sql",
        code: `-- Sargable date range hits 1MB Zone Maps cleanly:
WHERE call_date >= '2026-01-01' AND call_date < '2027-01-01';`,
        trap: "Keep indexed/sortkey columns naked on the left of '=' or '>='!"
      },
      {
        id: "4.17",
        round: "r1",
        tier: "p3",
        tags: ["v6"],
        mins: "3 min",
        title: "Q64. [Mentoring] SQL PR Code Review Checklist: What mistakes do you catch for junior engineers?",
        spoken: "I check five PR rules: sargable date predicates, explicit column projections instead of SELECT *, NULL safety via COALESCE/NULLIF, transactional idempotency on reruns, and EXPLAIN checks for unintended cross joins or DISTKEY shuffles.",
        intuition: [
          "Demonstrates concrete technical mentorship & governance ownership!"
        ],
        codeLang: "",
        code: "",
        trap: "Always verify left-join right filters stay inside ON, not WHERE!"
      }
    ]
  }
];
