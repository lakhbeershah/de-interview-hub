// Part 1: Priority-Sorted 9-Topic Question-Wise Data Engineer Interview Hub (Q1-Q64)
// Topics 1-4: Spark & PySpark (24 Qs), Databricks & Unity Catalog (8 Qs), Python Core & Coding (15 Qs), SQL & Redshift (17 Qs) = 64 Qs
// Tiers: p1 = Must-Know (90% Guaranteed), p2 = Core (Expected Round 1-2), p3 = Bonus

window.PREP_MODULES_PART1 = [
  {
    id: "spark",
    week: "Topic 1 · 24 Questions (Q1–Q24)",
    title: "Spark, PySpark Architecture, Tuning & Live Coding",
    goal: "Grouped cleanly: Architecture & Plans -> Execution, Joins & Partitioning -> Skew, OOM & UDFs -> Live PySpark Coding.",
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
  -> Physical Plan (Cost Model Winner) -> DAG -> Stages -> Tasks on Executors`,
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
          "<strong>Keyword to dictate:</strong> &ldquo;Unified umbrella entry point introduced in Spark 2.0.&rdquo;"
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
          "<strong>Golden Formula:</strong> Actions = Jobs (<strong>1</strong>) | Wide + 1 = Stages (2+1=<strong>3</strong>) | 2048 MB / 128 MB = <strong>16 partitions = 16 tasks per stage</strong>."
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
          "<strong>Narrow (0 Shuffle):</strong> <code>filter</code>, <code>select</code>, <code>withColumn</code>, <code>coalesce</code>. <strong>Wide (Shuffle):</strong> <code>groupBy</code>, <code>join</code>, <code>repartition</code>, <code>orderBy</code>."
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
          "<strong>Increase / balance skew:</strong> <code>repartition(n)</code>. <strong>Shrink before S3 write:</strong> <code>coalesce(n)</code>."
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
          "<strong>Partitioning:</strong> Physical S3 folders (low-cardinality dates/regions). <strong>Bucketing:</strong> Fixed hash buckets (high-cardinality join keys)."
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
          "<strong>13 cores vs 10 partitions:</strong> <strong>3 cores sit idle</strong>. <strong>5 cores/executor</strong> is the industry sweet spot."
        ],
        codeLang: "text",
        code: `1000 GB / 128 MB = ~8,000 partitions
10 nodes x (16 cores, 64 GB RAM) -> reserve 1 OS core/node = 15 usable cores
3 executors/node x 5 cores = ~29 executors (minus Driver) x 5 cores = 145 parallel slots`,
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
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        mins: "5 min",
        title: "Q11. How do you optimize a slow PySpark job and handle Data Skewness (e.g., job stuck at 99%)?",
        spoken: "When a Spark job finishes 199 of 200 tasks in seconds and stalls at 99%, one skewed key—such as NULL or a massive hospital ID—is overloading a single partition. My step-by-step fix is filtering out NULLs before joins, enabling Spark 3 Adaptive Query Execution (AQE) with skewJoin enabled, or applying Key Salting—appending a random salt 0..N to the big table's key and exploding 0..N on the small dimension so the hot key spreads across workers. Alongside skew fixes, I use Broadcast Joins, column pruning, Parquet format, avoid slow row-by-row Python UDFs, and tune shuffle partitions cleanly.",
        intuition: [
          "<strong>5 Optimization Levers:</strong> Broadcast small dims + Filter early + <strong>AQE Skew Join / Salting</strong> + Built-in SQL functions (no Python UDF) + Tune shuffle partitions."
        ],
        codeLang: "python",
        code: `spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

big_salted = big_df.withColumn("s_key", concat(col("key"), lit("_"), floor(rand() * 10)))`,
        trap: "Why check Spark UI Stages -> Summary Metrics? Skew shows when Max Task Duration is 50x longer than Median Task Duration!"
      },
      {
        id: "1.12",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        diagram: "oom_diagram",
        mins: "4 min",
        title: "Q12. What is the difference between Driver OOM and Executor OOM, and how do you fix each?",
        spoken: "Driver OOM crashes the coordinator node and happens when huge data returns to the Driver—most commonly calling collect() or toPandas() on an unaggregated table, forcing a broadcast join on a multi-GB dataset, or massive query trees. We fix it by removing collect() (use take(20) or direct S3 writes), lowering/controlling broadcast sizes, or raising spark.driver.memory. Executor OOM crashes worker nodes due to skewed partitions, exploding arrays without filtering, over-caching huge DataFrames in RAM, or too little memoryOverhead. We fix it with repartition(), MEMORY_AND_DISK persistence, AQE skew handling, and raising spark.executor.memoryOverhead.",
        intuition: [
          "<strong>Driver OOM:</strong> <code>collect()</code>, <code>toPandas()</code>, giant Broadcast. <strong>Executor OOM:</strong> Skewed partition, <code>explode()</code> blowup, heavy RAM cache."
        ],
        codeLang: "",
        code: "",
        trap: "Does df.show(20) cause Driver OOM? Normally no—show(20) only pulls 20 rows onto Driver."
      },
      {
        id: "1.13",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q13. What is the difference between cache(), persist(), and checkpoint(), and when does caching hurt?",
        spoken: "cache() is shorthand for persist(StorageLevel.MEMORY_AND_DISK) on DataFrames (MEMORY_ONLY on RDDs) so Spark keeps an intermediate DataFrame reused across multiple Actions instead of recomputing from S3. persist() lets us choose explicit storage tiers like MEMORY_AND_DISK_SER or DISK_ONLY. Unlike cache/persist which keep the full DAG lineage, checkpoint() materializes data cleanly to HDFS/S3 and cuts the lineage graph—essential for deep iterative or streaming DAGs so Driver memory doesn't blow up. Caching HURTS performance when a DataFrame is used only once, doesn't fit in RAM causing GC thrashing, or blocks partition pruning.",
        intuition: [
          "Always call <code>unpersist()</code> once finished, and <strong>never cache</strong> a DataFrame read by just 1 Action!"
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
        tags: ["v6"],
        mins: "4 min",
        title: "Q14. Explain Spark 3 Adaptive Query Execution (AQE) — what 3 runtime optimizations does it perform?",
        spoken: "Before Spark 3, query plans stayed fixed at compile time based on static metadata. With AQE enabled in Spark 3 and Databricks, Spark dynamically re-optimizes the Physical Plan between Shuffle stages using real runtime sizes and row statistics. AQE automatically handles three bottlenecks: coalescing tiny post-shuffle partitions into right-sized chunks, converting a Sort-Merge Join into a Broadcast Hash Join mid-flight if filters shrink one side under threshold, and automatically splitting skewed join partitions.",
        intuition: [
          "<strong>3 AQE Powers:</strong> Coalesce shuffle partitions + Sort-Merge &rarr; Broadcast switch + Dynamic Skew split."
        ],
        codeLang: "python",
        code: `spark.conf.set("spark.sql.adaptive.enabled", "true")`,
        trap: "Does AQE optimize queries with zero shuffles (narrow only)? No—AQE optimizes at Shuffle Exchange stage boundaries!"
      },
      {
        id: "1.15",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q15. What DataFrame write modes exist, and why should you avoid calling withColumn() in a loop?",
        spoken: "The four standard Spark write modes are overwrite, append, ignore, and errorIfExists—and in production we pair overwrite with partitionOverwriteMode='dynamic' so reruns replace only the affected date folders. Separately, withColumn() adds or transforms columns like bonus = salary * 0.10. However, calling withColumn() inside a Python loop 30+ times nests 30 separate Project nodes in the Catalyst plan, slowing Driver planning drastically; instead collect expressions into one single select() call.",
        intuition: [
          "Set <code>partitionOverwriteMode = dynamic</code> so overwrite never wipes unrelated S3 date partitions!"
        ],
        codeLang: "python",
        code: `spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
df.write.mode("overwrite").partitionBy("call_date").parquet("s3://refined/calls/")`,
        trap: "Without dynamic mode, mode('overwrite') deletes the ENTIRE target table directory!"
      },
      {
        id: "1.16",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q16. Why are standard Python UDFs slow in PySpark, and how does pandas_udf fix it?",
        spoken: "Standard Python UDFs force Spark executors to serialize every single row out of the JVM via Pickle into a separate Python worker process, execute row-by-row, and serialize back—preventing Catalyst and Tungsten optimizations and choking throughput. Instead, we always prefer built-in pyspark.sql.functions which run natively inside the JVM. Whenever custom Python logic like SciPy/Pandas math is truly unavoidable, we use a vectorized @pandas_udf powered by Apache Arrow, which passes columnar Arrow batches cleanly in zero-copy chunks rather than row-by-row serialization.",
        intuition: [
          "<strong>Priority Order:</strong> Spark Built-in SQL functions (fastest) &rarr; <code>@pandas_udf</code> Arrow Vectorized Batch &rarr; Avoid scalar Python UDFs!"
        ],
        codeLang: "python",
        code: `import pandas as pd
from pyspark.sql.functions import pandas_udf

@pandas_udf("double")
def add_bonus(s: pd.Series) -> pd.Series:
    return s * 1.10`,
        trap: "Can Catalyst see inside a pandas_udf for predicate pushdown? No—built-in Spark functions are always best when available."
      },
      {
        id: "1.17",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "3 min",
        title: "Q17. Explain Spark Shared Variables: Broadcast Variables vs Accumulators.",
        spoken: "Broadcast Variables distribute a read-only copy of a small lookup dataset (like country codes or pricing dict) efficiently once per executor instead of re-sending it with every individual task closure, saving network overhead. Accumulators are write-only shared counters (from executors back to Driver) used strictly for telemetry—such as counting malformed corrupt records or bad rows skipped across worker nodes during an ETL job, readable only on the Driver.",
        intuition: [
          "<strong>Broadcast:</strong> Read-only Driver &rarr; Executors. <strong>Accumulator:</strong> Executors &rarr; Driver write-only counter."
        ],
        codeLang: "python",
        code: `bad_rows = spark.sparkContext.accumulator(0)
# Inside task: bad_rows.add(1)  |  On Driver: print(bad_rows.value)`,
        trap: "Accumulator gotcha inside Transformations: Because Spark lazily retries failed tasks or recomputes uncached RDDs, accumulator updates inside transformations can double-count—use Actions or DataFrame metrics for exact auditing!"
      },
      {
        id: "1.18",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q18. Spark Structured Streaming Basics: How do Watermarking and trigger(availableNow=True) work?",
        spoken: "Structured Streaming treats an append stream (like S3 Auto Loader files or Kafka topics) as an unbounded table using micro-batches with exact checkpoint offset tracking in S3. Because real events sometimes arrive late due to network delays, Watermarking (.withWatermark('event_time', '10 minutes')) tells Spark how long to hold stateful aggregation windows before dropping stale state and finalizing outputs. And in cost-sensitive AWS batch/near-real-time pipelines, trigger(availableNow=True) processes all pending files incrementally across multiple controlled micro-batches and then shuts down compute cleanly instead of idling 24/7.",
        intuition: [
          "<code>availableNow=True</code> is the secret weapon for batch cost savings with streaming reliability!"
        ],
        codeLang: "python",
        code: `(stream_df.withWatermark("event_time", "10 minutes")
          .groupBy(window("event_time", "5 minutes"), "doctor_id").count()
          .writeStream.trigger(availableNow=True)
          .option("checkpointLocation", "s3://chk/stream/").start("s3://refined/out/"))`,
        trap: "What happens without a checkpointLocation in Structured Streaming? Spark fails on restart and loses exactly-once state recovery!"
      },
      {
        id: "1.19",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        mins: "5 min",
        title: "Q19. PySpark Coding: Read raw CSVs with Explicit Schema & Quarantine Corrupt Records cleanly.",
        spoken: "In production ETL we never want a few corrupted CSV rows to fail an entire 3 GB batch OR pass silently as NULL garbage. So I define an explicit StructType containing a special _corrupt_record StringType field, read in PERMISSIVE mode with columnNameOfCorruptRecord='_corrupt_record', cache cleanly, split where _corrupt_record IS NULL for Refined Parquet output, and route _corrupt_record IS NOT NULL rows straight to an S3 Quarantine path for alerting and replay.",
        intuition: [
          "<strong>3 Modes:</strong> <code>PERMISSIVE</code> (quarantine with <code>_corrupt_record</code>), <code>DROPMALFORMED</code> (silent drop), <code>FAILFAST</code> (crash job)."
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
        trap: "Why cache `raw` before splitting `clean_df` and `bad_df`? Without cache(), Spark reads and parses the raw CSV twice!"
      },
      {
        id: "1.20",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        mins: "5 min",
        title: "Q20. PySpark Coding: Flatten Nested JSON Arrays (explode_outer) & Deduplicate via Window.",
        spoken: "When Round 2 interviewers give nested API JSON with arrays like orders -> items, first I extract nested fields and unpack arrays with explode_outer()—because plain explode() silently drops rows whose array is NULL or empty! Next, to keep only the latest record per primary key, I create a Window partitioned by id ordered by updated_at DESC, assign row_number(), filter rn = 1, and drop the helper column.",
        intuition: [
          "<code>explode_outer</code> preserves parent rows when arrays are null/empty (just like SQL LEFT JOIN)."
        ],
        codeLang: "python",
        code: `from pyspark.sql import Window
from pyspark.sql.functions import col, explode_outer, row_number

flat_df = raw_df.withColumn("item", explode_outer("items")).select("order_id", "updated_at", col("item.sku").alias("sku"))
w = Window.partitionBy("order_id", "sku").orderBy(col("updated_at").desc())
dedup_df = flat_df.withColumn("rn", row_number().over(w)).filter("rn = 1").drop("rn")`,
        trap: "Don't forget .drop('rn') after deduplicating!"
      },
      {
        id: "1.21",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        mins: "5 min",
        title: "Q21. PySpark Coding: Left Anti Join (find missing rows) & Ambiguous Column Join Safety.",
        spoken: "To find rows present in staging that haven't loaded into target yet, I use a Left Anti Join, returning left-side rows with zero match on the right without pulling right-side columns. Whenever two DataFrames share extra columns like updated_at, passing join key names as strings or lists like df1.join(df2, ['rx_id'], 'left') avoids duplicate join keys and prevents Ambiguous Column Reference errors.",
        intuition: [
          "<strong>Left Anti Join = SQL <code>NOT EXISTS</code></strong> | <strong>Left Semi Join = SQL <code>EXISTS</code></strong> cleanly in PySpark!"
        ],
        codeLang: "python",
        code: `new_records = stg_df.join(target_df, on="rx_id", how="left_anti")`,
        trap: "If you pass condition `df1.id == df2.id` instead of string `'id'`, Spark creates BOTH `id` columns—referencing `df.id` later throws AnalysisException!"
      },
      {
        id: "1.22",
        round: "r1",
        tier: "p3",
        tags: [],
        mins: "3 min",
        title: "Q22. Why don't we use Hadoop MapReduce anymore? What drawbacks did Spark solve?",
        spoken: "MapReduce wrote intermediate mapper results to HDFS disk at every step, causing heavy disk I/O latency across multi-stage pipelines. Spark runs in-memory DAG computation, making pipelines 10 to 100 times faster, and replaces complex Java mapper/reducer boilerplate with Python, SQL, and DataFrame APIs.",
        intuition: [
          "MapReduce = slow Disk I/O + Java boilerplate; Spark = In-Memory DAG + Python/SQL DataFrames."
        ],
        codeLang: "",
        code: "",
        trap: "Spark replaces MapReduce compute—S3 or HDFS still remains the storage layer."
      },
      {
        id: "1.23",
        round: "r1",
        tier: "p3",
        tags: [],
        mins: "3 min",
        title: "Q23. What is the difference between RDD and DataFrame? When would you ever use RDDs?",
        spoken: "RDDs are Spark's low-level immutable partition collections telling Spark HOW to process raw objects without schemas—missing Catalyst and Tungsten optimizations and incurring Python serialization overhead. DataFrames organize data into named schemas optimized by Catalyst and Tungsten. I only touch RDDs for completely unstructured binary streams; 99% of production ETL uses DataFrames.",
        intuition: [
          "<code>RDD</code> = HOW, no Catalyst. <code>DataFrame</code> = WHAT, schema-aware, Catalyst + Tungsten."
        ],
        codeLang: "",
        code: "",
        trap: "Dataset typed API exists in Scala/Java only, not Python."
      },
      {
        id: "1.24",
        round: "r1",
        tier: "p3",
        tags: [],
        mins: "3 min",
        title: "Q24. What is the difference between DAG and Lineage Graph in Spark?",
        spoken: "Lineage Graph belongs to RDD fault recovery—recording parent-to-child RDD derivation so Spark can recompute lost partitions if an executor fails. A DAG (Directed Acyclic Graph) is the higher-level job execution plan created by the DAG Scheduler grouping all transformations into Shuffle-separated Stages sent to Executors.",
        intuition: [
          "Lineage Graph = Fault tolerance; DAG = Stage-by-stage execution roadmap."
        ],
        codeLang: "",
        code: "",
        trap: "Inspect execution plans anytime via df.explain(True)."
      }
    ]
  },
  {
    id: "databricks",
    week: "Topic 2 · 8 Questions (Q25–Q32)",
    title: "Databricks, Delta Lake & Unity Catalog (v6 Cert Aligned)",
    goal: "Directly defends your 'Databricks Certified DE Associate (2026)' certification & modern market Databricks questions!",
    tasks: [
      {
        id: "2.1",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        diagram: "unity_catalog",
        mins: "5 min",
        title: "Q25. Explain Databricks Unity Catalog: 3-Level Namespace, Governance, Lineage & External Locations.",
        spoken: "Unity Catalog is Databricks' centralized fine-grained governance solution across all workspaces, replacing legacy workspace-isolated Hive Metastore. It uses a 3-level namespace—catalog.schema.table (for instance pharma_prod.gold.fact_calls)—to organize data cleanly across dev, qa, and prod. Under one unified metastore, we manage standard ANSI SQL RBAC permissions down to row and column masking levels, track automatic end-to-end table and column Data Lineage, discover assets seamlessly, and secure S3 bucket access safely through IAM-backed Storage Credentials and External Locations rather than embedding AWS keys in cluster configs.",
        intuition: [
          "<strong>3-Level Namespace:</strong> <code>catalog.schema.table</code> (e.g., <code>prod.conformed.dim_doctor</code>).",
          "<strong>Key Features:</strong> Centralized RBAC (GRANT SELECT), Automatic Lineage, Audit Logs, Storage Credentials + External Locations (no cluster AWS keys!)."
        ],
        codeLang: "sql",
        code: `USE CATALOG pharma_prod;
SELECT doctor_id, territory FROM conformed.dim_doctor;
GRANT SELECT ON TABLE conformed.dim_doctor TO \`bi_analysts\`;`,
        trap: "Difference between Storage Credential and External Location in Unity Catalog? Storage Credential wraps the AWS IAM Role/ARN only; External Location binds a Storage Credential to a specific S3 bucket URL path!"
      },
      {
        id: "2.2",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q26. Managed Tables vs External (Unmanaged) Tables in Databricks — What happens on DROP TABLE?",
        spoken: "For a Managed Table, Databricks controls BOTH metadata inside Unity Catalog/Metastore AND the physical Delta data files inside managed cloud storage—so running DROP TABLE deletes both the catalog entry AND the underlying Parquet/Delta data files (after retention). For an External Table created with an explicit LOCATION 's3://company-refined/...', Databricks manages only catalog metadata while the data files remain under our S3 lake layout—so running DROP TABLE removes ONLY the metadata pointer and keeps all underlying S3 files safe and untouched.",
        intuition: [
          "<strong>Classic Associate Exam &amp; Interview Trap:</strong> <code>DROP TABLE managed_tbl</code> deletes data + metadata; <code>DROP TABLE external_tbl</code> keeps S3 data intact!"
        ],
        codeLang: "sql",
        code: `-- External Table (S3 data survives DROP TABLE):
CREATE TABLE prod.gold.claims
USING DELTA LOCATION 's3://company-refined/delta/claims/';`,
        trap: "When should you use External Tables vs Managed? Use Managed UC tables inside clean Unity Catalog isolated storage, and External tables when external AWS Athena/Glue tools share those S3 paths!"
      },
      {
        id: "2.3",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q27. Explain Delta Lake ACID Transactions (_delta_log), Time Travel & Delta MERGE INTO Upsert.",
        spoken: "Plain Parquet on S3 has zero ACID guarantees—a mid-job crash leaves partial corrupt outputs and concurrent readers break. Delta Lake adds an atomic JSON transaction log (_delta_log) alongside Parquet data files in S3. Every insert, update, or delete writes an atomic version commit inside _delta_log via optimistic concurrency control—enabling ACID isolation, schema enforcement/evolution, Time Travel audits with VERSION AS OF, and clean idempotent SCD/upsert operations using Delta MERGE INTO without rewriting whole partitions manually.",
        intuition: [
          "<strong>ACID Secret:</strong> Parquet files + atomic JSON <code>_delta_log/</code> commits = full warehouse reliability on S3!",
          "Know both SQL <code>MERGE INTO</code> and Python <code>DeltaTable.forPath(...).merge(...)</code>."
        ],
        codeLang: "python",
        code: `from delta.tables import DeltaTable
tgt = DeltaTable.forPath(spark, "s3://refined/delta/claims")
(tgt.alias("t").merge(stg_df.alias("s"), "t.rx_id = s.rx_id")
   .whenMatchedUpdateAll()
   .whenNotMatchedInsertAll()
   .execute())
# Time Travel check: spark.read.option("versionAsOf", 5).load(...)`,
        trap: "Why doesn't Delta allow dirty reads while a job is writing? Readers always read the last committed snapshot version inside _delta_log!"
      },
      {
        id: "2.4",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "5 min",
        title: "Q28. Resume v6: Step Functions -> Databricks Workflows Migration, Secret Scopes & Production Debugging.",
        spoken: "When upstream Product Metrics tables moved onto Databricks Lakehouse, polling large payloads back into AWS Step Functions hit API limits and split observability. Migrating workflows cleanly inside Databricks Workflows unified multi-task notebook orchestration, parameterized runs via dbutils.widgets, managed credentials securely via Databricks Secret Scopes, and centralized retries and alerts. When a Databricks job fails in production, I check the failed Workflow Task run UI for the Driver stack trace, check custom CloudWatch/DBFS logger paths, and inspect the Spark UI Stages/Executors tabs for skew, schema drift, or OOM.",
        intuition: [
          "Mention <code>dbutils.secrets.get()</code> (redacted as <code>[REDACTED]</code> in logs!) and <code>dbutils.widgets</code> for parameterized daily workflows."
        ],
        codeLang: "",
        code: "",
        trap: "Why never hardcode S3/JDBC passwords in Databricks notebooks? Use Databricks Secret Scopes backed by AWS Secrets Manager or encrypted scopes!"
      },
      {
        id: "2.5",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q29. Databricks Auto Loader (cloudFiles) vs COPY INTO — How do you ingest millions of S3 files incrementally?",
        spoken: "Both ingest S3 files incrementally without re-reading processed files, but they solve different scales. COPY INTO is a simple SQL command ideal for smaller batches of thousands of files—checking file logs each time it runs. Databricks Auto Loader uses Structured Streaming with cloudFiles format and scales smoothly to millions of files: in file-notification mode using S3 Event/SQS notifications (no expensive S3 list calls!) and RocksDB checkpoint state, it tracks exactly-once ingestion, infers/evolves schemas safely via cloudFiles.schemaEvolutionMode, and isolates unparseable fields inside _rescued_data.",
        intuition: [
          "<strong>Thousands of files + SQL convenience:</strong> <code>COPY INTO</code>. <strong>Millions of files + schema evolution + rescued data:</strong> <strong>Auto Loader (`cloudFiles`)</strong>!"
        ],
        codeLang: "python",
        code: `(spark.readStream.format("cloudFiles")
  .option("cloudFiles.format", "json")
  .option("cloudFiles.schemaLocation", "s3://chk/schemas/rx/")
  .load("s3://raw/rx/")
  .writeStream.option("checkpointLocation", "s3://chk/rx/")
  .trigger(availableNow=True).toTable("prod.bronze.rx_raw"))`,
        trap: "Why does Auto Loader save massive S3 costs at scale? File Notification mode listens via SQS/SNS instead of issuing costly S3 LIST API scans over millions of objects!"
      },
      {
        id: "2.6",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q30. Liquid Clustering (CLUSTER BY) vs Partitioning vs OPTIMIZE ZORDER BY & VACUUM Retention.",
        spoken: "Traditionally Delta tables relied on Hive-style Partitioning for low-cardinality dates plus OPTIMIZE ZORDER BY to compact small files and colocate filtered columns—which required expensive full data rewrites whenever filter columns changed. Databricks Liquid Clustering (CLUSTER BY (doctor_id, call_date)) replaces both: it incrementally adapts data layout on multi-dimensional keys without creating skewed tiny folder directories, making queries fast as filter patterns evolve. Alongside optimization, VACUUM cleans unreferenced old Parquet files after the default 7-day (168 hour) safety window—though running VACUUM prematurely destroys Time Travel history.",
        intuition: [
          "<strong>Evolution:</strong> Partitioning + Z-Ordering &rarr; <strong>Liquid Clustering (`CLUSTER BY`)</strong> on modern Databricks!",
          "<strong>Default VACUUM retention:</strong> <strong>7 days (168 hours)</strong> to protect active readers &amp; Time Travel."
        ],
        codeLang: "sql",
        code: `ALTER TABLE prod.gold.calls CLUSTER BY (territory_id, call_date);
OPTIMIZE prod.gold.calls;`,
        trap: "Why does Databricks block `VACUUM RETAIN 0 HOURS` by default? Because concurrent jobs still reading older snapshot files would crash cleanly unless retention check is explicitly overridden!"
      },
      {
        id: "2.7",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q31. Databricks Architecture (Control Plane vs Data Plane), Job Clusters vs All-Purpose & Photon Engine.",
        spoken: "Databricks separates Control Plane and Data Plane cleanly for enterprise security. Control Plane runs inside Databricks' cloud hosting notebooks, Unity Catalog services, Workflows scheduler, and web UI, while the Data Plane (Spark/EC2 worker clusters AND your S3 buckets) runs strictly inside YOUR own AWS VPC—meaning raw pharma data never leaves your cloud account! For FinOps, we run scheduled production Workflows strictly on ephemeral Job Compute clusters (costing ~50%+ less per DBU than interactive All-Purpose clusters) and enable Photon—Databricks' C++ vectorized execution engine that accelerates SQL aggregations and joins massively.",
        intuition: [
          "<strong>Control Plane:</strong> UI, Jobs Scheduler, Notebooks (Databricks side). <strong>Data Plane:</strong> Compute EC2s + Your S3 data (stays inside YOUR AWS VPC!).",
          "Always switch production Workflows to <strong>Job Compute</strong>, NEVER All-Purpose clusters!"
        ],
        codeLang: "",
        code: "",
        trap: "Does Photon speed up Python UDFs? No—Photon accelerates native Spark SQL/DataFrame C++ execution cleanly, not custom Python UDF loops!"
      },
      {
        id: "2.8",
        round: "r1",
        tier: "p3",
        tags: ["v6"],
        mins: "4 min",
        title: "Q32. Delta Live Tables (DLT) / Declarative Pipelines vs Standard Notebooks & PySpark Unit Testing.",
        spoken: "Delta Live Tables (DLT / Lakeflow Declarative Pipelines) lets us declare Bronze, Silver, and Gold streaming/materialized tables with built-in EXPECT data-quality rules (warn, drop, or fail pipeline on null IDs) while Databricks handles dependency DAG ordering and cluster auto-scaling automatically—unlike manual notebook orchestration. For standard PySpark repos before deploying via CI/CD, we test transformation functions modularly in pytest by passing tiny local SparkSession fixture DataFrames and asserting exact schema and values (using chispa/assert_df_equality) so logic bugs fail locally before cloud runs.",
        intuition: [
          "<strong>DLT Quality Rules:</strong> <code>CONSTRAINT valid_id EXPECT (doctor_id IS NOT NULL) ON VIOLATION DROP ROW</code>!"
        ],
        codeLang: "python",
        code: `def test_clean_nulls(spark):
    inp = spark.createDataFrame([("D1", 10.0), (None, 5.0)], ["id", "amt"])
    out = clean_fn(inp)
    assert out.count() == 1`,
        trap: "How do you make PySpark code easily unit-testable? Keep DataFrame transform functions pure (`df -> df`) separate from `spark.read` / `df.write` I/O calls!"
      }
    ]
  },
  {
    id: "python",
    week: "Topic 3 · 15 Questions (Q33–Q47)",
    title: "Python Core Theory & Live Round 2 Coding",
    goal: "Generators, Decorators, Memory, OOPS, API Pagination + complete Round 2 Arrays/Strings/HashMaps.",
    tasks: [
      {
        id: "3.1",
        round: "r1",
        tier: "p1",
        tags: ["python"],
        mins: "4 min",
        title: "Q33. Python Generators (yield vs return) & Iterators — Why are Generators critical in Data Engineering?",
        spoken: "A normal function using return builds the entire result list in memory at once and hands it back, which can crash an AWS Lambda or worker when reading a 10 million-line CSV or API stream. A Generator uses the yield keyword instead: it returns a lazy iterator that pauses execution after each yielded item, retains its local state, and produces the next record strictly on demand using next() or a for loop—keeping memory usage O(1) constant space regardless of file size. In ETL scripts I use generators to stream large log files, paginate Salesforce API responses chunk-by-chunk, and save memory.",
        intuition: [
          "<code>return</code> builds full list in RAM &rarr; exits forever. <code>yield</code> produces 1 item &rarr; pauses &rarr; O(1) RAM!"
        ],
        codeLang: "python",
        code: `def stream_errors(filepath):
    with open(filepath) as f:
        for line in f:
            if "ERROR" in line:
                yield line.strip()`,
        trap: "Can you iterate over the same generator object twice? No—generators exhaust once consumed!"
      },
      {
        id: "3.2",
        round: "r1",
        tier: "p1",
        tags: ["python"],
        mins: "4 min",
        title: "Q34. Explain Python Decorators, Lambda functions, map/filter & List/Dict Comprehensions.",
        spoken: "A Decorator is a higher-order wrapper function using @decorator syntax that adds cross-cutting behavior—such as retry backoff for API calls, execution timing logs, or auth checks—around an existing function without changing its source code. Inside it we wrap target functions using *args, **kwargs, and @functools.wraps. Lambda builds quick inline functions passed to sorted(key=lambda...) or map/filter, while PEP 8 favors readable List/Dict comprehensions.",
        intuition: [
          "Use <code>@wraps(fn)</code> inside custom decorators so <code>fn.__name__</code> metadata stays intact."
        ],
        codeLang: "python",
        code: `import time
from functools import wraps

def log_time(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        t0 = time.time()
        res = fn(*args, **kwargs)
        print(f"{fn.__name__}: {time.time()-t0:.2f}s")
        return res
    return wrapper`,
        trap: "Why prefer List Comprehensions [x*2 for x in arr if x>0] over map/filter + lambda? Cleaner readability and faster execution."
      },
      {
        id: "3.3",
        round: "r2",
        tier: "p1",
        tags: ["python"],
        mins: "4 min",
        title: "Q35. Which Python data structure do you choose (List, Tuple, Set, Dict) and what is their lookup speed?",
        spoken: "A List is ordered and mutable, great for sequences, but 'x in list' scans O(n) linearly. A Tuple is ordered and immutable, ideal for coordinates and valid as dictionary keys. A Set holds unique items with O(1) hash lookup for fast deduplication. A Dict stores key-value pairs with O(1) hash lookup—essential in Round 2 coding for counting frequencies, grouping records, and solving Two Sum instead of O(n^2) loops.",
        intuition: [
          "Never check <code>x in list</code> inside a loop—convert to a <code>set</code> or <code>dict</code> first for O(1) speed!"
        ],
        codeLang: "python",
        code: `counts = {}
for rx in ["TRX", "NRX", "TRX"]:
    counts[rx] = counts.get(rx, 0) + 1`,
        trap: "Can a List or Set be a dictionary key? No—only hashable immutable types (int, str, tuple of immutables)."
      },
      {
        id: "3.4",
        round: "r2",
        tier: "p1",
        tags: ["python"],
        mins: "6 min",
        title: "Q36. Python Coding: Reverse an array in-place and find the Second Largest element WITHOUT sort/max/reverse.",
        spoken: "To reverse a list without built-ins, I place two pointers—left at index 0 and right at len(arr) - 1—swapping inward until left >= right in O(n) time and O(1) space. To find the Second Largest without sort(), I initialize first and second to float('-inf'). Scanning once: if x > first, demote old first into second and update first = x; else if x > second and x != first, update second = x.",
        intuition: [
          "Initialize with <code>float('-inf')</code> (supports negatives!) and guard against max duplicates with <code>x != first</code>."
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
        trap: "Without 'x != first', [20, 20, 8] would wrongly return 20!"
      },
      {
        id: "3.5",
        round: "r2",
        tier: "p1",
        tags: ["python"],
        mins: "5 min",
        title: "Q37. Python Coding: Two Sum in O(n) using HashMap & Find Missing Number in 0..N.",
        spoken: "Rather than O(n^2) nested loops, I walk the list once with enumerate(nums) maintaining a dictionary mapping seen value to index. For each value x, I check if needed = target - x exists in the dict BEFORE inserting x—returning [seen[needed], i] in O(n) time. For Missing Number in 0..N, subtracting sum(nums) from n*(n+1)//2 gives O(n) time and O(1) space.",
        intuition: [
          "Check dict BEFORE inserting x so target = 6 doesn't falsely pair index 0 (3) with itself!"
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
        trap: "If input array is sorted, Two Pointers reduces space from O(n) to O(1)!"
      },
      {
        id: "3.6",
        round: "r2",
        tier: "p1",
        tags: ["python"],
        mins: "5 min",
        title: "Q38. Python Coding: Remove duplicates keeping original order & Move all zeroes to the end in-place.",
        spoken: "Because set(arr) loses ordering, I pair a seen Set for O(1) checks with an output List, appending unseen items in O(n) time. To move zeroes to the end in-place, I track slow write pointer pos = 0; as the fast pointer scans right, every non-zero swaps with arr[pos] and increments pos.",
        intuition: [
          "Slow/fast pointer swap moves zeroes in O(n) time and O(1) extra space."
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
        trap: "Mention Python >=3.7 dict-key shortcut `list(dict.fromkeys(arr))` AFTER writing the clean loop!"
      },
      {
        id: "3.7",
        round: "r2",
        tier: "p1",
        tags: ["python", "v6"],
        mins: "5 min",
        title: "Q39. Python Coding: Flatten a nested Veeva / Salesforce JSON payload into a flat dict.",
        spoken: "Nested REST payloads have dicts inside lists inside dicts. I write a clean recursive helper flatten_json(obj, prefix='', out=None), initializing out = {} inside to avoid mutable default bugs, recursing on dict keys and list indices, and saving primitive leaf values directly into out[prefix].",
        intuition: [
          "Always use <code>out=None</code> and initialize <code>out = {}</code> inside the function body!"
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
        trap: "Remember: Handle empty lists [] explicitly if downstream requires empty keys retained."
      },
      {
        id: "3.8",
        round: "r1",
        tier: "p2",
        tags: ["python"],
        mins: "4 min",
        title: "Q40. Python Theory: Explain *args & **kwargs, Shallow Copy vs Deep Copy, and 'is' vs '=='.",
        spoken: "*args collects variable positional arguments as a Tuple; **kwargs collects keyword arguments as a Dict. Shallow copy duplicates only the outer reference container so nested lists still mutate together; Deep copy clones all nested structures recursively. '==' checks value equality whereas 'is' checks exact memory identity—so always write 'if x is None', never '== None'.",
        intuition: [
          "<code>==</code> = values match; <code>is</code> = same object ID in RAM."
        ],
        codeLang: "python",
        code: `import copy
a = [[1, 2], [3, 4]]
shallow = copy.copy(a)     # Nested inner list still shared!
deep = copy.deepcopy(a)    # Independent clone`,
        trap: "Small integers -5..256 are interned by CPython, so `256 is 256` can be True while `1000 is 1000` is False—never use `is` for numbers!"
      },
      {
        id: "3.9",
        round: "r1",
        tier: "p2",
        tags: ["python"],
        mins: "4 min",
        title: "Q41. Explain try/except/else/finally, Mutable Default Arguments & Python GIL.",
        spoken: "Inside exception blocks, try runs risky code, except handles specific errors, else runs ONLY if no exception occurred, and finally ALWAYS runs for connection cleanup. Never write default lists like def f(a=[]) because default objects evaluate once at definition time and leak across calls—use None. Lastly, CPython's GIL executes one Python bytecode thread per process, so use threading for I/O-bound REST calls and multiprocessing or Spark for CPU work.",
        intuition: [
          "I/O-bound = Threading; CPU-bound = Multiprocessing or Spark!"
        ],
        codeLang: "python",
        code: `try: conn = connect()
except IOError as e: log(e); raise
else: commit()
finally: conn.close()`,
        trap: "Does finally run even if try executes a return statement? Yes—always!"
      },
      {
        id: "3.10",
        round: "r1",
        tier: "p2",
        tags: ["python"],
        mins: "4 min",
        title: "Q42. Python OOPS Basics: Class, __init__, self, Inheritance & Base Connector Pattern in ETL.",
        spoken: "In Data Engineering pipelines, I use OOP cleanly to avoid duplicating ingestion boilerplate across sources. A class encapsulates connection state and transform methods cleanly: __init__ sets instance attributes via self pointing to that object, while a base DataExtractor class defines shared retry/logging logic that child classes like S3Extractor or VeevaAPIExtractor inherit cleanly via super().__init__() and override fetch() without copy-pasting boilerplate.",
        intuition: [
          "Keep OOP answer practical for DE: <code>BaseExtractor</code> &rarr; S3/API child classes via Inheritance &amp; <code>super()</code>."
        ],
        codeLang: "python",
        code: `class BaseExtractor:
    def __init__(self, source): self.source = source
    def run(self): raise NotImplementedError

class VeevaExtractor(BaseExtractor):
    def run(self): return f"Fetching {self.source}"`,
        trap: "What does `self` represent? Reference to the specific calling object instance passed automatically as first parameter!"
      },
      {
        id: "3.11",
        round: "r2",
        tier: "p2",
        tags: ["python", "v6"],
        mins: "5 min",
        title: "Q43. Python Coding: Paginate REST API Records cleanly with Exponential Backoff Retries.",
        spoken: "When extracting Salesforce or Veeva REST endpoints in Python without overwhelming rate limits, I wrap requests.get inside a retry loop checking for HTTP 429 or 5xx status codes with time.sleep(2 ** attempt) exponential backoff, and stream pages cleanly inside a while-loop advancing next_page cursor or offset—yielding records lazily so memory stays minimal.",
        intuition: [
          "Mention <code>raise_for_status()</code>, <code>timeout=10</code>, HTTP <code>429</code> backoff, and lazy <code>yield</code> pagination!"
        ],
        codeLang: "python",
        code: `import time, requests

def fetch_pages(base_url):
    url = base_url
    while url:
        for attempt in range(3):
            resp = requests.get(url, timeout=10)
            if resp.status_code == 200:
                break
            time.sleep(2 ** attempt)
        resp.raise_for_status()
        data = resp.json()
        yield from data.get("records", [])
        url = data.get("nextPageUrl")`,
        trap: "Always pass `timeout=10` to requests.get()—without a timeout, a hung socket can block an entire Glue or Lambda job forever!"
      },
      {
        id: "3.12",
        round: "r2",
        tier: "p2",
        tags: ["python"],
        mins: "5 min",
        title: "Q44. Python Coding: Check Anagram, Palindrome & First Non-Repeating Character in a string.",
        spoken: "For Anagram, confirm equal lengths, count character frequencies up in one dict for s1 and down for s2 returning False immediately on deficit in O(n) time. For First Non-Repeating char, pass 1 counts frequencies and pass 2 walks the string returning the first char with count == 1.",
        intuition: [
          "Two O(n) passes preserve input character order cleanly."
        ],
        codeLang: "python",
        code: `def first_unique_char(s):
    freq = {}
    for ch in s: freq[ch] = freq.get(ch, 0) + 1
    for i, ch in enumerate(s):
        if freq[ch] == 1: return i, ch
    return -1, None`,
        trap: "Clarify with interviewer whether whitespace/case matter before running palindrome checks."
      },
      {
        id: "3.13",
        round: "r2",
        tier: "p2",
        tags: ["python", "v6"],
        mins: "5 min",
        title: "Q45. Python Coding: Aggregate Totals by doctor_id from ETL Dicts & Reverse Words in a Sentence.",
        spoken: "For aggregating dict lists, loop once using totals[k] = totals.get(k, 0) + (row.get('calls') or 0) safely guarding None values in O(n) time. To reverse word order cleanly without reversing letters, sentence.split() collapses extra spaces and slicing or two-pointers swaps word tokens cleanly.",
        intuition: [
          "<code>row.get('calls') or 0</code> safely handles <code>None</code> values without TypeError!"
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
        trap: "Remember s.split() vs s.split(' ') on consecutive spaces!"
      },
      {
        id: "3.14",
        round: "r2",
        tier: "p2",
        tags: ["python"],
        mins: "5 min",
        title: "Q46. Python Coding: Detect Longest Failure Streak in Logs & Merge Overlapping Intervals.",
        spoken: "For longest FAIL streak, track current_streak and max_streak resetting on PASS in O(n). For Merge Intervals [[1,3],[2,6],[8,10]], sort by start time first, then compare next_start against merged[-1][1]—extending max end if overlapping, else appending a new interval in O(n log n).",
        intuition: [
          "Always sort by start time first before merging overlapping windows!"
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
        trap: "Check <= vs < on touching boundaries like [1,4],[4,5]."
      },
      {
        id: "3.15",
        round: "r2",
        tier: "p3",
        tags: ["python"],
        mins: "5 min",
        title: "Q47. Python DSA Bonus: Longest Substring Without Repeating Characters (Sliding Window O(n)).",
        spoken: "Using a two-pointer Sliding Window (left, right) plus a last_seen dictionary storing each character's latest index, if ch was already seen inside the active window (last_seen[ch] >= left), advance left straight to last_seen[ch] + 1, update last_seen[ch] = right, and track max window length in O(n) time.",
        intuition: [
          "Check <code>last_seen[ch] >= left</code> so stale matches outside our current window don't move <code>left</code> backward!"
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
        trap: "Trace 'abba' carefully to show why `>= left` prevents left moving back from index 2 to 1!"
      }
    ]
  },
  {
    id: "sql",
    week: "Topic 4 · 17 Questions (Q48–Q64)",
    title: "SQL, PostgreSQL & Amazon Redshift Interview Q&A",
    goal: "Fundamentals & NULL traps -> Redshift RA3/70% tuning -> Live SQL Coding (Top-N, Self-Join, Dedup, MoM, Pivot, Streaks).",
    tasks: [
      {
        id: "4.1",
        round: "r1",
        tier: "p1",
        tags: [],
        mins: "3 min",
        title: "Q48. What is the logical SQL execution order, and WHERE vs HAVING vs UNION ALL?",
        spoken: "SQL evaluates FROM/JOIN first, WHERE filters individual rows, GROUP BY forms groups, HAVING filters aggregated groups, SELECT (and Window Functions) computes expressions/aliases, DISTINCT deduplicates, ORDER BY sorts, and LIMIT caps output rows—explaining why SELECT aliases fail in WHERE. UNION performs an expensive distinct sort removing duplicates, whereas UNION ALL appends cleanly without deduplication overhead and runs far faster.",
        intuition: [
          "<strong>Mnemonic:</strong> <strong>F-J-W-G-H-S-D-O-L</strong>. Filter rows in <code>WHERE</code> early before <code>GROUP BY</code>."
        ],
        codeLang: "",
        code: "",
        trap: "Wrap window functions inside a CTE before filtering them in WHERE (Postgres/Redshift lack QUALIFY keyword)."
      },
      {
        id: "4.2",
        round: "r1",
        tier: "p1",
        tags: [],
        mins: "4 min",
        title: "Q49. How do NULLs behave in INNER/LEFT/FULL Joins, COUNT(*), and COALESCE? (Join Count Puzzle)",
        spoken: "NULL means unknown, so NULL never equals NULL in a join or '=' check. For Table A=[1, 1, NULL] and B=[1, NULL]: INNER JOIN yields 2 rows; LEFT JOIN yields 3 rows; FULL OUTER JOIN yields 4 rows. Similarly, COUNT(*) counts NULL rows while COUNT(col) skips NULLs, and NULLIF(qty, 0) safely prevents divide-by-zero crashes alongside COALESCE(val, 0).",
        intuition: [
          "<strong>A=[1,1,NULL], B=[1,NULL]:</strong> INNER=<strong>2</strong>, LEFT=<strong>3</strong>, FULL=<strong>4</strong>."
        ],
        codeLang: "sql",
        code: `SELECT COUNT(*) AS total, COUNT(email) AS non_null,
       COALESCE(amount, 0) / NULLIF(qty, 0) AS unit_price
FROM orders;`,
        trap: "Never filter the right-side table inside WHERE on a LEFT JOIN—it turns it silently into an INNER JOIN!"
      },
      {
        id: "4.3",
        round: "r1",
        tier: "p1",
        tags: [],
        mins: "4 min",
        title: "Q50. Critical SQL NULL Trap: Why does NOT IN fail if subquery contains NULL, vs NOT EXISTS?",
        spoken: "This is one of the biggest production SQL traps: if you write WHERE doctor_id NOT IN (SELECT doctor_id FROM excluded_doctors) and excluded_doctors has even ONE NULL value, the entire NOT IN expression evaluates to UNKNOWN (x != NULL is UNKNOWN), causing the query to return ZERO rows silently! Using NOT EXISTS or a LEFT JOIN ... WHERE right.id IS NULL safely ignores NULLs and performs much better with indexes or hash anti-joins.",
        intuition: [
          "<strong>Rule:</strong> Never trust <code>NOT IN (subquery)</code> unless column is strictly <code>NOT NULL</code>—always default to <strong><code>NOT EXISTS</code></strong>!"
        ],
        codeLang: "sql",
        code: `-- SAFE (immune to NULLs in excluded table):
SELECT d.doctor_id FROM doctors d
WHERE NOT EXISTS (
  SELECT 1 FROM excluded e WHERE e.doctor_id = d.doctor_id
);`,
        trap: "Why does NOT IN fail? SQL 3-valued logic (`a != b AND a != NULL` evaluates to `UNKNOWN`, so WHERE rejects every row!)."
      },
      {
        id: "4.4",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q51. What is the difference between ROW_NUMBER(), RANK(), and DENSE_RANK()?",
        spoken: "For scores [100, 100, 90]: ROW_NUMBER assigns unique sequential numbers 1, 2, 3 (ideal for deduplication keeping strictly 1 row per group). RANK assigns ties equal rank with gaps as 1, 1, 3. DENSE_RANK assigns ties equal rank WITHOUT gaps as 1, 1, 2—making DENSE_RANK the standard choice for 2nd or Nth highest salary questions.",
        intuition: [
          "<strong>[100, 100, 90]:</strong> <code>ROW_NUMBER</code>=1,2,3 | <code>RANK</code>=1,1,3 | <code>DENSE_RANK</code>=1,1,2."
        ],
        codeLang: "sql",
        code: `SELECT name, dept_id, salary,
  ROW_NUMBER() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS rn,
  RANK()       OVER (PARTITION BY dept_id ORDER BY salary DESC) AS rnk,
  DENSE_RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS drnk
FROM employees;`,
        trap: "Break ties deterministically in ROW_NUMBER() with extra ORDER BY columns like updated_at DESC, emp_id DESC."
      },
      {
        id: "4.5",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "6 min",
        title: "Q52. Resume Deep Dive: How did you cut SQL / PL-SQL batch runtime by 70% on 100GB+ datasets?",
        spoken: "On our 100GB+ pharma datasets spanning 20+ tables at TCS, batch stored procedures in PostgreSQL and Redshift were missing SLAs. Analyzing EXPLAIN plans revealed four bottlenecks: cursor loops instead of set-based joins, non-sargable date functions like YEAR(created_at) disabling index/zone-map pruning, full table reloads instead of incremental watermarks, and misaligned join keys causing Redshift cross-node shuffles. Refactoring loops into set-based staging joins, rewriting sargable date ranges, aligning Redshift DISTKEY/SORTKEY, moving to incremental loads, and scheduling ANALYZE/VACUUM cut total execution runtime by 70%.",
        intuition: [
          "<strong>Anchor Numbers:</strong> <strong>100GB+ datasets, 20+ tables, 70% faster execution</strong>."
        ],
        codeLang: "sql",
        code: `-- Sargable date range hits Redshift SORTKEY 1MB Zone Maps:
WHERE call_date >= '2026-01-01' AND call_date < '2027-01-01';`,
        trap: "Sargable = Search ARGument ABLE—keep columns unwrapped on the left side of '=' or '>='!"
      },
      {
        id: "4.6",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q53. Postgres B-Tree Indexes vs Redshift DISTKEY, SORTKEY, ANALYZE & VACUUM — how do they differ?",
        spoken: "PostgreSQL is an OLTP row-store using B-Tree indexes. Amazon Redshift is a columnar MPP warehouse with zero B-Tree indexes—instead using DISTKEY (KEY, ALL, or EVEN) to co-locate matching join keys on the same compute slice preventing shuffles, and SORTKEY to store min-max Zone Maps per 1 MB block so queries skip up to 90% of blocks on range filters. Scheduling ANALYZE refreshes planner statistics and VACUUM re-sorts data and reclaims deleted row tombstones.",
        intuition: [
          "<strong>DISTSTYLEs:</strong> <code>KEY</code> (large join co-location), <code>ALL</code> (replicate tiny dims), <code>EVEN</code> (round-robin)."
        ],
        codeLang: "",
        code: "",
        trap: "Avoid adding excessive indexes onto heavy Postgres staging bulk-load tables—slows INSERT throughput!"
      },
      {
        id: "4.7",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "5 min",
        title: "Q54. v6 Grill: What Redshift cluster node size, Postgres engine version & WLM queues did you run for 100GB+?",
        spoken: "Amazon Redshift is a cloud-managed MPP service built on PostgreSQL 8.0.2 client wire protocol with AWS-managed patches. For our 100GB+ pharma datasets across 20+ tables (reaching ~200–300 GB uncompressed with history), we ran a multi-node RA3 cluster using ra3.xlplus nodes (2 to 4 nodes depending on environment, 4 vCPUs and 32 GB RAM/node backed by S3 Redshift Managed Storage—superior to legacy dc2.large coupled local SSDs). We configured separate WLM queues with Short Query Acceleration (SQA) so long nightly ETL stored procedures never stalled Tableau dashboards.",
        intuition: [
          "<strong>Memorize cold:</strong> <code>ra3.xlplus</code> (2–4 nodes), managed <code>PG 8.0.2</code> protocol, <strong>WLM + SQA</strong> separating ETL vs Tableau!"
        ],
        codeLang: "sql",
        code: `SELECT version();
SELECT COUNT(DISTINCT node) AS compute_nodes FROM stv_slices;`,
        trap: "RA3 vs DC2? DC2 couples fixed local SSD (160 GB/node) to compute; RA3 scales S3-backed Managed Storage cleanly!"
      },
      {
        id: "4.8",
        round: "r2",
        tier: "p1",
        tags: [],
        mins: "5 min",
        title: "Q55. SQL Coding: Find 2nd Highest / Top-N Salary per Dept & Employees Earning More Than Manager.",
        spoken: "For 2nd highest salary per department handling ties cleanly, wrap DENSE_RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) in a CTE and filter WHERE drnk = 2. For employees earning more than their manager, self-join employees e JOIN employees m ON e.manager_id = m.emp_id WHERE e.salary > m.salary.",
        intuition: [
          "DENSE_RANK handles equal top salaries without failing like LIMIT/OFFSET!"
        ],
        codeLang: "sql",
        code: `WITH ranked AS (
  SELECT emp_id, dept_id, salary,
         DENSE_RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS drnk
  FROM employees
)
SELECT * FROM ranked WHERE drnk = 2;

SELECT e.emp_name, e.salary, m.salary AS mgr_sal
FROM employees e JOIN employees m ON e.manager_id = m.emp_id
WHERE e.salary > m.salary;`,
        trap: "Self-join rule: check e.manager_id = m.emp_id carefully (not reversed!)."
      },
      {
        id: "4.9",
        round: "r2",
        tier: "p1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q56. SQL Coding: Find Duplicate Rows and Safely Deduplicate a Production Table.",
        spoken: "Check duplicates with GROUP BY pk HAVING COUNT(*) > 1. To deduplicate keeping the newest row, assign ROW_NUMBER() OVER (PARTITION BY rx_id ORDER BY updated_at DESC) inside a CTE. In Redshift, rebuild cleanly with WHERE rn = 1 into staging and swap via ALTER TABLE RENAME to avoid deleted row tombstones; in PostgreSQL, delete via ctid WHERE rn > 1.",
        intuition: [
          "Always specify <code>ORDER BY updated_at DESC</code> to retain the freshest row!"
        ],
        codeLang: "sql",
        code: `WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY rx_id ORDER BY updated_at DESC) AS rn
  FROM stg_claims
)
SELECT * FROM ranked WHERE rn = 1;`,
        trap: "In PostgreSQL without a PK column, delete duplicates via hidden physical tuple `ctid`."
      },
      {
        id: "4.10",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "3 min",
        title: "Q57. What is the difference between DELETE, TRUNCATE, and DROP?",
        spoken: "DELETE is row-by-row DML supporting WHERE filters and rollback logging. TRUNCATE is instant DDL deallocating all pages without row logging or WHERE filtering while keeping table structure. DROP removes both table data AND schema structure/constraints permanently.",
        intuition: [
          "<code>DELETE</code> (WHERE, slow DML) vs <code>TRUNCATE</code> (instant full wipe, keeps schema) vs <code>DROP</code> (deletes table schema)."
        ],
        codeLang: "",
        code: "",
        trap: "Unlike MySQL/Oracle, PostgreSQL and Redshift actually let TRUNCATE and DROP roll back inside explicit BEGIN...ROLLBACK blocks!"
      },
      {
        id: "4.11",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q58. Explain SQL Keys (Primary vs Unique vs Foreign), Constraints & ACID Properties.",
        spoken: "A Primary Key uniquely identifies every row and cannot contain NULL (one per table); a Unique Key enforces uniqueness while allowing NULLs (multiple per table); a Foreign Key enforces referential integrity linking child columns to parent PK/UK. On transactions, ACID guarantees Atomicity (all-or-nothing commit), Consistency (valid constraints/rules before & after), Isolation (concurrent jobs don't see dirty uncommitted writes), and Durability (committed data survives crashes).",
        intuition: [
          "Note on Redshift: Redshift lets you declare PK/FK for query optimizer hints, though Redshift does NOT enforce uniqueness on INSERT—so ETL deduplication is mandatory!"
        ],
        codeLang: "",
        code: "",
        trap: "Great Redshift catch: Redshift PK/FK constraints are informational for the optimizer—you must dedup explicitly in ETL!"
      },
      {
        id: "4.12",
        round: "r1",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q59. Compare CTE vs Subquery vs Temp Table vs View / Materialized View.",
        spoken: "A CTE (WITH) boosts readability cleanly per query and allows recursion. Subqueries nest inline logic. A Temp Table physically stores session data on disk/RAM—ideal inside multi-step Redshift stored procedures when reusing heavy intermediate tables 3+ times instead of recalculating a CTE repeatedly. Standard Views rerun stored SQL each query, whereas Materialized Views physically persist pre-computed results for instant BI speed.",
        intuition: [
          "Use Temp Tables in stored procedures when an expensive join feeds 3+ downstream tables!"
        ],
        codeLang: "",
        code: "",
        trap: "Only Materialized Views cache physical data—regular Views do not cache results!"
      },
      {
        id: "4.13",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q60. Explain Amazon Redshift COPY vs UNLOAD and Redshift Spectrum.",
        spoken: "Redshift COPY reads multi-GB Parquet/CSV files from S3 in parallel across all slices via IAM roles—far faster than JDBC inserts. UNLOAD reverses the flow, exporting query results cleanly into partitioned S3 Parquet files. Redshift Spectrum lets Redshift compute run joins directly against cold S3 data via the Glue Catalog without paying to store old history inside Redshift SSD/RA3 storage.",
        intuition: [
          "<code>COPY</code>: S3 &rarr; Redshift | <code>UNLOAD</code>: Redshift &rarr; S3 Parquet | <code>Spectrum</code>: Query cold S3 in-place."
        ],
        codeLang: "sql",
        code: `UNLOAD ('SELECT * FROM rpt_sales WHERE year = 2025')
TO 's3://archive-bucket/sales_2025/'
IAM_ROLE 'arn:aws:iam::123456789012:role/RedshiftRole'
FORMAT AS PARQUET PARTITION BY (month);`,
        trap: "Pair COPY with a MANIFEST JSON file whenever external files dynamically appear in S3 during reads!"
      },
      {
        id: "4.14",
        round: "r2",
        tier: "p2",
        tags: [],
        mins: "5 min",
        title: "Q61. SQL Coding: Month-over-Month Growth (LAG) & Running Total (ROWS vs RANGE).",
        spoken: "Aggregate monthly revenue in a CTE, apply LAG(rev) OVER (ORDER BY m) to bring previous month's revenue onto each row, and divide safely using NULLIF(prev_rev, 0). For running totals, always specify ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW so duplicate date ties stay sequential rather than lumping together under default RANGE.",
        intuition: [
          "Always use <code>NULLIF(..., 0)</code> + explicit <code>ROWS BETWEEN</code>!"
        ],
        codeLang: "sql",
        code: `WITH mo AS (SELECT DATE_TRUNC('month', dt) AS m, SUM(amt) AS rev FROM sales GROUP BY 1)
SELECT m, rev,
  ROUND((rev - LAG(rev) OVER (ORDER BY m)) * 100.0 / NULLIF(LAG(rev) OVER (ORDER BY m), 0), 2) AS mom_pct,
  SUM(rev) OVER (ORDER BY m ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS run_tot
FROM mo;`,
        trap: "Why does `LAST_VALUE()` often return the wrong row unless paired with `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`? Default window frame ends at CURRENT ROW!"
      },
      {
        id: "4.15",
        round: "r2",
        tier: "p2",
        tags: [],
        mins: "4 min",
        title: "Q62. SQL Coding: Pivot Rows into Columns in a Single Scan (Conditional Aggregation).",
        spoken: "Rather than joining the same table 4 times for Q1–Q4 columns, Conditional Aggregation puts CASE WHEN directly inside SUM(), pivoting rows cleanly across every SQL dialect in a single table scan.",
        intuition: [
          "Works identically in Postgres, Redshift, Spark SQL, and Databricks!"
        ],
        codeLang: "sql",
        code: `SELECT doctor_id,
  SUM(CASE WHEN qtr = 'Q1' THEN rx_count ELSE 0 END) AS q1_rx,
  SUM(CASE WHEN qtr = 'Q2' THEN rx_count ELSE 0 END) AS q2_rx
FROM quarterly_calls GROUP BY doctor_id;`,
        trap: "Use COUNT(DISTINCT CASE WHEN ... THEN id END) when counting conditional unique IDs."
      },
      {
        id: "4.16",
        round: "r2",
        tier: "p3",
        tags: [],
        mins: "5 min",
        title: "Q63. SQL Coding Bonus: Find Users / Doctors with 3+ Consecutive Days Activity (Gaps & Islands).",
        spoken: "Take distinct (doctor_id, call_date) first, assign ROW_NUMBER() OVER (PARTITION BY doctor_id ORDER BY call_date), and subtract that integer sequence from call_date—consecutive days yield a constant group key. Group by (doctor_id, island) HAVING COUNT(*) >= 3.",
        intuition: [
          "<code>date - row_number = constant group key</code> for unbroken streaks!"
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
        trap: "Always deduplicate same-day visits via DISTINCT before numbering days!"
      },
      {
        id: "4.17",
        round: "r1",
        tier: "p3",
        tags: ["v6"],
        mins: "3 min",
        title: "Q64. SQL PR Code Review Checklist: What do you look for when mentoring junior engineers?",
        spoken: "In SQL code reviews I verify five habits: sargable date/range WHERE filters, explicit column names instead of SELECT *, NULL safety via COALESCE/NULLIF, idempotent transactional DELETE+INSERT/MERGE reruns, and EXPLAIN checks for cross joins or wrong DISTKEY shuffles.",
        intuition: [
          "Shows genuine senior PR leadership directly aligned with Resume v6!"
        ],
        codeLang: "",
        code: "",
        trap: "Catch left-join right-table predicates moved accidentally into WHERE!"
      }
    ]
  }
];
