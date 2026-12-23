// Part 1 of Question-Wise Data Engineer Interview Hub (v6 + Sumit Mittal Style + Accenture JD)
// Topics 1-3: Spark & PySpark (17 Qs), Python Hands-On Coding (9 Qs), SQL & Redshift (10 Qs) = 36 Qs

window.PREP_MODULES_PART1 = [
  {
    id: "spark",
    week: "Topic 1 · 17 Questions",
    title: "Spark & PySpark Architecture, Tuning & Scenarios",
    goal: "Word-for-word spoken interview answers inspired by real mock interviews + your Databricks & PySpark v6 resume experience.",
    tasks: [
      {
        id: "1.1",
        round: "r1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q1. How does Spark architecture work behind the scenes when you submit a job?",
        spoken: "Whenever we submit a Spark application, the Driver program starts first and reads our code. Before touching any data, Spark checks our table and column names against the Catalog to validate syntax and metadata, creating an Unresolved Logical Plan and then a Resolved Logical Plan. Next, the Catalyst Optimizer applies rule-based and cost-based optimizations—like predicate pushdown—to pick the best execution strategy and build the Physical Plan. The Physical Plan generates a DAG of stages split by shuffle boundaries, and the Cluster Manager allocates Worker Executors so tasks run in parallel in memory across partitions.",
        intuition: [
          "<strong>4 Plan Steps (Catalyst):</strong> Unresolved Logical Plan &rarr; Catalog Validation &rarr; Resolved Logical Plan &rarr; Optimized Logical Plan &rarr; Physical Plans (cost-based winner).",
          "<strong>Driver vs Executors:</strong> Driver coordinates & holds DAG/SparkSession; Executors hold partitioned data and run tasks.",
          "<strong>Why mention Catalog first:</strong> Showing you know syntax checks fail BEFORE cluster compute wastes money impresses interviewers."
        ],
        codeLang: "text",
        code: `Code (DataFrame / SQL)
  -> Unresolved Logical Plan (syntax check)
  -> Catalog Check -> Resolved Logical Plan
  -> Catalyst Optimizer (Predicate Pushdown, Projection Pruning)
  -> Physical Plan (Winner via Cost Model)
  -> DAG Scheduler -> Stages (by shuffle) -> Tasks on Executors`,
        trap: "Interviewer may ask: Which part actually runs your Python/SQL loop? Answer: The Executors run tasks inside worker nodes; only collect() brings data back to the Driver."
      },
      {
        id: "1.2",
        round: "r1",
        tags: [],
        mins: "3 min",
        title: "Q2. What is the unique feature of SparkSession compared to older SparkContext or HiveContext?",
        spoken: "Earlier in Spark 1.x, developers had to initialize separate entry points—SparkContext for RDDs, SQLContext for DataFrames, and HiveContext for Hive tables. Starting from Spark 2.0, SparkSession acts as a single unified umbrella entry point for everything. Under the hood it wraps SparkContext, SQLContext, and HiveContext together, so with one spark object we can read CSVs, run SQL queries, configure cluster settings, or access spark.sparkContext whenever needed.",
        intuition: [
          "<strong>Key phrase to say:</strong> &ldquo;SparkSession is a single unified umbrella entry point introduced in Spark 2.0.&rdquo;",
          "<strong>Inside it:</strong> Holds <code>SparkContext</code>, <code>SQLContext</code>, and <code>HiveContext</code>."
        ],
        codeLang: "python",
        code: `from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .appName("ETL_Pipeline")
    .enableHiveSupport()
    .getOrCreate())

# Underlying SparkContext still accessible:
sc = spark.sparkContext`,
        trap: "Follow-up: Can we have multiple SparkSessions in one JVM? Yes, via spark.newSession() (isolated temp views/configs, shares underlying SparkContext)."
      },
      {
        id: "1.3",
        round: "r1",
        tags: [],
        mins: "4 min",
        title: "Q3. Why don't we use Hadoop MapReduce anymore? What problems did Spark solve?",
        spoken: "The biggest drawback of MapReduce was heavy disk I/O. After every map and reduce step, MapReduce wrote intermediate results back to HDFS disk, making multi-step pipelines very slow. Spark solved this with in-memory computation using distributed RAM and DAGs, which makes it 10 to 100 times faster. Second, MapReduce forced us to write verbose Java mapper-reducer classes, whereas Spark gives high-level DataFrames and Spark SQL across Python, SQL, Scala, and Java—letting us think in clean tables rather than map-reduce plumbing.",
        intuition: [
          "<strong>Point 1 (Speed):</strong> In-memory computing (10–100x faster) vs MapReduce disk writes after every stage.",
          "<strong>Point 2 (API & Languages):</strong> Python/SQL/Scala DataFrames vs complex Java-heavy MapReduce code.",
          "<strong>Point 3 (DAG Optimization):</strong> Spark optimizes multi-step pipelines globally before executing."
        ],
        codeLang: "",
        code: "",
        trap: "Follow-up: Does Spark replace HDFS/S3 storage? No! Spark is a compute engine only; storage still sits in S3 or HDFS."
      },
      {
        id: "1.4",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q4. Why is Spark called Lazy? How does Lazy Evaluation actually optimize your pipeline?",
        spoken: "Spark transformations like filter, select, or withColumn are lazy because they do not run immediately when written—they just build a logical DAG plan. Execution starts only when an Action like count, show, or write is called. Suppose I read 10 columns, run heavy joins, and apply a filter at step 10. If Spark wasn't lazy, it would read and shuffle useless rows first. Because Spark is lazy, Catalyst sees the whole plan upfront, pushes the filter down to the S3/Parquet reader (Predicate Pushdown), and prunes unused columns before scanning disk.",
        intuition: [
          "<strong>Say this example aloud:</strong> &ldquo;If my filter is at step 10, lazy evaluation lets Catalyst push it before the join or file scan so we shuffle 90% less data.&rdquo;",
          "<strong>Two benefits:</strong> Predicate Pushdown (filter early) + Column Pruning (read only required columns)."
        ],
        codeLang: "python",
        code: `df = (spark.read.parquet("s3://refined/claims/")
      .select("rx_id", "amount", "state") # Column pruning
      .filter("state = 'NY'"))             # Pushed down to Parquet footer
# Nothing executes until Action:
df.write.mode("overwrite").parquet("s3://reporting/ny_claims/")`,
        trap: "Follow-up: Name 3 Actions vs 3 Transformations. Actions: count(), collect(), write(), show(), take(). Transformations: filter(), select(), join(), groupBy()."
      },
      {
        id: "1.5",
        round: "r1",
        tags: [],
        mins: "4 min",
        title: "Q5. What is the difference between RDD and DataFrame? When would you use an RDD?",
        spoken: "An RDD—Resilient Distributed Dataset—is Spark's low-level foundational structure. Behind the scenes every DataFrame still compiles down to RDDs, but in raw RDDs we specify HOW to process data and lose the schema and Catalyst Optimizer. A DataFrame organizes data into named columns with a known schema, so Spark uses Catalyst and Tungsten binary memory optimizations, making DataFrames far faster and cleaner in Python. I only touch RDDs when handling completely unstructured binary/text streams with zero fixed schema; 99% of production ETL uses DataFrames.",
        intuition: [
          "<strong>Contrast clearly:</strong> RDD = schema-less, tells Spark <em>HOW</em>, no Catalyst optimization, slower in Python (serialization overhead). DataFrame = schema-aware, tells Spark <em>WHAT</em>, uses Catalyst + Tungsten.",
          "<strong>Note:</strong> Dataset API is typed for Scala/Java, not PySpark."
        ],
        codeLang: "",
        code: "",
        trap: "Follow-up: Can Python lambdas inside RDDs cause slowness? Yes—data must leave JVM for the Python worker process row-by-row."
      },
      {
        id: "1.6",
        round: "r1",
        tags: [],
        mins: "3 min",
        title: "Q6. What is the difference between DAG and Lineage Graph in Spark?",
        spoken: "Both track transformations, but at different levels. A Lineage graph belongs specifically to RDD fault tolerance—it records which parent RDD created which child RDD so if a partition crashes in memory, Spark can recompute that missing partition from scratch. A DAG—Directed Acyclic Graph—is the higher-level execution plan created by the DAG Scheduler across the whole job. It shows the sequence of transformations grouped into Stages separated by shuffle boundaries and feeds straight into the Task Scheduler.",
        intuition: [
          "<strong>Lineage Graph:</strong> RDD-to-RDD dependency history &rarr; gives Spark fault tolerance.",
          "<strong>DAG:</strong> Job-level execution roadmap &rarr; divides transformations into Stages &amp; Tasks."
        ],
        codeLang: "",
        code: "",
        trap: "Tip: Use toDebugString() on RDD or explain() on DataFrame to inspect the plan!"
      },
      {
        id: "1.7",
        round: "r1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q7. Explain Jobs, Stages & Tasks — If I have 2 Wide Transformations, 1 Action, and 2 GB data, how many Jobs/Stages/Tasks?",
        spoken: "In Spark, 1 Action creates 1 Job. Whenever a Wide Transformation—like groupBy or join—causes a shuffle, Spark cuts a new Stage, so N wide transformations give N + 1 Stages. Finally, each stage launches 1 Task per partition. Since Spark's default block or split size is 128 MB, 2 GB (2048 MB) divided by 128 MB equals 16 partitions. Therefore, for 1 Action, 2 Wide Transformations, and 2 GB data: Spark creates 1 Job, 3 Stages, and 16 Tasks per stage (around 48 tasks total across the 3 stages).",
        intuition: [
          "<strong>Golden Formula to Memorize:</strong> Actions = Jobs (<strong>1</strong>). Wide Transformations + 1 = Stages (2 + 1 = <strong>3</strong>). Partitions = Tasks per stage (2048 MB / 128 MB = <strong>16</strong>).",
          "<strong>Important distinction:</strong> Say <em>16 parallel tasks inside each stage</em> (48 task executions total across 3 stages)."
        ],
        codeLang: "text",
        code: `Given: 1 Action, 2 Wide Transformations, 2 GB Data (128 MB default split)
- Jobs   = Number of Actions = 1
- Stages = Wide Transforms + 1 = 2 + 1 = 3 Stages
- Tasks per Stage = 2048 MB / 128 MB = 16 Tasks/Stage (48 total tasks)`,
        trap: "Follow-up: Why didn't Narrow transformations add stages? Because Narrow transforms run inside the same partition without network shuffle!"
      },
      {
        id: "1.8",
        round: "r1",
        tags: [],
        mins: "3 min",
        title: "Q8. What is the difference between Narrow and Wide Transformations? Give examples.",
        spoken: "In a Narrow Transformation, each input partition feeds into only one output partition on the same executor—there is zero data movement or network shuffle across nodes, and the partition count stays unchanged. Examples are filter, map, select, and withColumn. In a Wide Transformation, computing the result requires combining rows from multiple partitions across different nodes, triggering an expensive disk and network shuffle and starting a new Stage. Examples include groupBy, join, distinct, orderBy, and repartition.",
        intuition: [
          "<strong>Narrow (No Shuffle):</strong> 1-to-1 partition mapping. Same stage. Examples: <code>filter</code>, <code>select</code>, <code>withColumn</code>.",
          "<strong>Wide (Shuffle):</strong> Many-to-many data exchange across nodes. Breaks into new stage. Examples: <code>groupBy</code>, <code>join</code>, <code>orderBy</code>, <code>distinct</code>."
        ],
        codeLang: "",
        code: "",
        trap: "Trick Question: Is coalesce() narrow or wide? Coalesce(k, shuffle=False) is Narrow (merges locally); repartition() is always Wide (full shuffle)!"
      },
      {
        id: "1.9",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q9. What is the difference between repartition() and coalesce()? Can we decrease partitions using repartition?",
        spoken: "repartition() performs a full network shuffle using hash or round-robin distribution, so it can either increase or decrease partitions and produces evenly balanced partition sizes. coalesce() is meant strictly for decreasing partitions—it avoids a full shuffle by merging existing partitions locally on the same executor. Yes, technically we CAN reduce partitions using repartition(), and we should do so only if data is badly skewed and needs uniform rebalancing; otherwise, for shrinking partitions before writing Parquet to S3, coalesce() is much faster and cheaper.",
        intuition: [
          "<strong>Rule of thumb:</strong> Increase partitions or fix skew &rarr; <code>repartition(n)</code>. Shrink partitions before S3 write &rarr; <code>coalesce(n)</code>.",
          "<strong>Catch with coalesce:</strong> Merging without shuffle can create uneven partition sizes, and pushing down too low (e.g., <code>coalesce(1)</code>) bottlenecks upstream parallelism."
        ],
        codeLang: "python",
        code: `# Before writing output to S3, reduce tiny files cheaply:
df.coalesce(4).write.mode("overwrite").parquet("s3://refined/sales/")

# If skewed or scaling UP parallelism:
df_balanced = df.repartition(16, "region_id")`,
        trap: "Interview Trap: If I do df.coalesce(1).write..., why might earlier stages become slow? Because upstream narrow transforms before coalesce run at reduced parallelism unless an exchange sits between!"
      },
      {
        id: "1.10",
        round: "r1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q10. How do you size Executors and CPU Cores for a 1000 GB dataset? What if I assign 13 cores to 10 partitions?",
        spoken: "First, for 10 partitions, there is zero point assigning 13 CPU cores—only 10 tasks exist, so at most 10 cores run in parallel and 3 cores sit completely idle; if the job isn't urgent I could even run 5 cores so it completes in 2 waves. Second, for sizing a 1000 GB dataset from scratch: at 128 MB per partition, we get roughly 8,000 partitions. Instead of fat executors that cause GC delays or thin 1-core executors, industry best practice is 5 CPU cores per executor for peak HDFS/S3 throughput, leaving 1 core and ~1-2 GB per node for OS/YARN overhead. From executor count times cores we allocate enough executor RAM—keeping 2–3x overhead over active partition memory—and fine-tune via Spark UI.",
        intuition: [
          "<strong>13 cores vs 10 partitions answer:</strong> 1 Core = 1 Task = 1 Partition max at a time. Remaining <strong>3 cores sit idle</strong>!",
          "<strong>Thin vs Fat Executor Rule:</strong> <strong>5 cores/executor</strong> hits the sweet spot between HDFS/S3 I/O throughput and JVM Garbage Collection pauses.",
          "<strong>Math to speak confidently:</strong> 1000 GB / 128 MB &asymp; 8,000 partitions &rarr; start with 5-core executors and tune via Spark UI."
        ],
        codeLang: "text",
        code: `Example Calculation (5-Core Sweet Spot):
Assume 10 nodes x (16 vCPU, 64 GB RAM):
- Reserve 1 core + ~4 GB per node for OS/Agent -> 15 usable cores, 60 GB/node
- 5 cores/executor -> 3 executors per node (30 executors total, minus 1 for Driver)
- ~29 executors x 5 cores = 145 parallel slots, ~18 GB RAM/executor (incl. overhead)`,
        trap: "Follow-up: Why not give 1 executor 50 CPU cores (Fat Executor)? Beyond 5 cores, HDFS/S3 concurrent I/O degrades and large JVM heaps suffer long Stop-The-World Garbage Collection pauses."
      },
      {
        id: "1.11",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q11. What is the difference between Partitioning and Bucketing in S3 / Spark storage?",
        spoken: "Partitioning physically splits data into nested folders on S3 or HDFS based on distinct column values—for example, partitioning by year=2026/month=12. When our SQL or PySpark query filters WHERE month = 12, Spark or Athena uses Partition Pruning and skips scanning all other folders completely. However, high-cardinality columns like user_id or rx_id would create millions of tiny folders and break S3 performance. That is where Bucketing helps: Bucketing logically distributes data into a fixed number of bucket files inside folders using a hash of the high-cardinality join key, so repeated joins skip shuffling.",
        intuition: [
          "<strong>Partitioning = Physical folders</strong> (best for low-cardinality: <code>year</code>, <code>date</code>, <code>country</code>).",
          "<strong>Bucketing = Logical hash buckets</strong> (fixed bucket count; best for high-cardinality keys like <code>doctor_id</code> / <code>order_id</code> to avoid shuffles on joins)."
        ],
        codeLang: "python",
        code: `# Partitioning (creates physical date=YYYY-MM-DD folders)
df.write.partitionBy("call_date").parquet("s3://refined/calls/")

# Bucketing (fixed 32 hash buckets in Hive metastore / managed table)
df.write.bucketBy(32, "doctor_id").sortBy("doctor_id").saveAsTable("doctors_bucketed")`,
        trap: "Note: Spark bucketBy works with managed metastore tables (saveAsTable), not plain path-based parquet writes."
      },
      {
        id: "1.12",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q12. How does a Broadcast Join avoid shuffling? Broadcast Join vs Sort-Merge Join?",
        spoken: "Normally when joining two huge tables, Spark has to shuffle matching keys from both tables across the network so matching keys land on the same executor—which creates massive network I/O. If one table is small—such as a lookup or doctor territory table under 10 MB to 100 MB—Broadcast Join sends a full read-only copy of that small table to every Executor's memory. Now each Executor joins its local partitions of the big table directly against the in-memory small table with zero shuffling of the big table. If both tables are huge and won't fit in Driver/Executor memory, Spark falls back to Sort-Merge Join, which shuffles and sorts both sides cleanly on disk/memory.",
        intuition: [
          "<strong>Broadcast Join:</strong> Small table (&lt;10 MB auto threshold, configurable via <code>autoBroadcastJoinThreshold</code>) sent to Driver then every Executor &rarr; Big table stays put, <strong>0 shuffle</strong>!",
          "<strong>Sort-Merge Join:</strong> Default when both tables are large &rarr; shuffles + sorts both sides by join key."
        ],
        codeLang: "python",
        code: `from pyspark.sql.functions import broadcast

joined = big_fact_df.join(broadcast(small_dim_df), "doctor_id", "left")
# Wait: NEVER broadcast a multi-GB table or you'll trigger Driver OOM!`,
        trap: "Follow-up: Can Broadcast Join trigger an OOM error? Yes! Spark collects the small table onto the Driver first before broadcasting; broadcasting a 5 GB table crashes the Driver."
      },
      {
        id: "1.13",
        round: "r1",
        tags: ["v6"],
        mins: "3 min",
        title: "Q13. Is inferSchema=True efficient or enforcing an explicit StructType schema? Why?",
        spoken: "Explicitly enforcing a StructType schema is always much more efficient and safer in production. When we pass inferSchema=True while reading CSV or JSON, Spark triggers an extra hidden job to scan the entire file first just to guess data types, which doubles read latency and costs extra I/O—and can still mis-guess zip codes or IDs as integers instead of strings. By defining a StructType upfront, Spark reads the files in a single pass and catches corrupt records safely via badRecordsPath or PERMISSIVE mode.",
        intuition: [
          "<strong>Cost:</strong> <code>inferSchema=True</code> = <strong>2 passes</strong> (scan to guess + scan to read). Explicit <code>StructType</code> = <strong>1 pass</strong>.",
          "<strong>Safety:</strong> Prevents silent type bugs like leading-zero phone/account IDs turning into ints."
        ],
        codeLang: "python",
        code: `from pyspark.sql.types import StructType, StructField, StringType, DoubleType

schema = StructType([
    StructField("rx_id", StringType(), False),
    StructField("doctor_id", StringType(), True),
    StructField("amount", DoubleType(), True),
])
df = spark.read.schema(schema).option("header", "true").csv("s3://raw/rx/")`,
        trap: "Follow-up: Does Parquet need StructType? No! Parquet already stores metadata schema inside its footer."
      },
      {
        id: "1.14",
        round: "r1",
        tags: [],
        mins: "4 min",
        title: "Q14. What write modes exist in PySpark DataFrames, and what is withColumn() used for?",
        spoken: "In PySpark we commonly use four save modes when writing to S3 or Delta: overwrite, which deletes existing target data or dynamic partitions and writes fresh; append, which adds new rows alongside existing data; errorIfExists (the default), which fails safely if the folder already exists; and ignore, which silently skips writing if the path exists. In production ETL, we pair dynamic partition overwrite with append/merge to stay idempotent. Separately, withColumn() is used to add a new column or transform an existing column cleanly—for instance, computing a 10% bonus column from salary or casting timestamps.",
        intuition: [
          "<strong>4 Save Modes:</strong> <code>overwrite</code>, <code>append</code>, <code>ignore</code>, <code>errorIfExists</code>.",
          "<strong>withColumn Warning:</strong> Never call <code>withColumn()</code> inside a huge Python loop (20+ times) — it bloats the Catalyst plan; use one <code>select()</code> with multiple expressions instead!"
        ],
        codeLang: "python",
        code: `from pyspark.sql.functions import col

df2 = df.withColumn("bonus", col("salary") * 0.10)
df2.write.mode("overwrite").parquet("s3://refined/payroll/")`,
        trap: "Senior Bonus Tip: Calling withColumn() 50 times in a loop builds a huge Catalyst tree; group columns into one select() call instead!"
      },
      {
        id: "1.15",
        round: "r2",
        tags: ["v6"],
        mins: "5 min",
        title: "Q15. How do you optimize a slow PySpark job and fix Data Skew (e.g., job stuck at 99%)?",
        spoken: "When a Spark job crawls at 99%—say 199 of 200 tasks finish in 5 seconds and 1 task hangs for 20 minutes—that is classic Data Skew, where one hot key like NULL or a mega-hospital ID receives millions of rows. To fix skew and optimize PySpark, I filter NULLs early before joins, turn on Adaptive Query Execution (AQE) skewJoin in Spark 3, or use Salting—appending a random salt 0 to N to the skewed key in the big table and exploding the small table across 0 to N so the hot key spreads across multiple tasks. Alongside that, I use Broadcast Join for small tables, column pruning, Parquet format, and cache() only when a DataFrame is reused multiple times.",
        intuition: [
          "<strong>99% Stuck Clue:</strong> Look in Spark UI &rarr; Stage Tasks &rarr; Max Duration / Shuffle Read huge vs Median.",
          "<strong>5 Optimization Weapons:</strong> (1) Broadcast small tables, (2) Filter early / avoid <code>SELECT *</code>, (3) Handle Skew via <strong>AQE / NULL filtering / Key Salting</strong>, (4) Cache reused DFs (and <code>unpersist</code>!), (5) Avoid Python UDFs — use native <code>pyspark.sql.functions</code>."
        ],
        codeLang: "python",
        code: `spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

# Manual Key Salting when needed:
from pyspark.sql.functions import concat, lit, floor, rand, col
big_salted = big_df.withColumn("salted_key", concat(col("key"), lit("_"), floor(rand()*10)))`,
        trap: "Trap: Why are Python UDFs slow? They force JVM-to-Python row-by-row serialization and prevent Catalyst optimization—always prefer built-in Spark functions!"
      },
      {
        id: "1.16",
        round: "r2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q16. What is the difference between Driver OOM and Executor OOM, and how do you resolve each?",
        spoken: "Driver OOM crashes the coordinator JVM and happens when huge data is pulled back to the Driver—most commonly by calling df.collect() on a large DataFrame, broadcasting a multi-GB table in a broadcast join, or generating giant Python lists on the driver. The fix is removing collect() (use take(20) or write directly to S3), disabling/raising broadcast thresholds carefully, or increasing spark.driver.memory. Executor OOM happens on worker nodes due to skewed partitions, oversized cache/persist, or wide shuffles overflowing memory. We fix Executor OOM by increasing partitions with repartition(), removing unnecessary caching, avoiding explode() blowups, and bumping executor memoryOverhead.",
        intuition: [
          "<strong>Driver OOM causes:</strong> <code>collect()</code> on big data, large Broadcast table, huge SQL plan.",
          "<strong>Executor OOM causes:</strong> Data skew (1 giant partition), heavy <code>cache()</code>, complex aggregations/<code>explode()</code>, insufficient <code>memoryOverhead</code>."
        ],
        codeLang: "",
        code: "",
        trap: "Quick Answer: Where does OOM happen on df.toPandas()? On the DRIVER—never run .toPandas() on unaggregated multi-GB Spark DataFrames!"
      },
      {
        id: "1.17",
        round: "r1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q17. When a Databricks / PySpark job fails in production, how do you debug it? (+ Your Step Functions -> Databricks migration)",
        spoken: "When a production Databricks job fails, first I open the failed Workflow run UI to see which exact notebook task failed and capture the Python stack trace from Driver stdout/stderr or our structured CloudWatch/DBFS logger path. Second, I open the Spark UI Stages and Executors tabs to check whether the root cause was an upstream missing schema, S3 IAM permission error, Data Skew timeout, or OOM. In fact, in my Product Metrics pipeline, we migrated orchestration from AWS Step Functions to Databricks Workflows specifically because the source data moved to Databricks, Step Functions was hitting payload/API limits pulling large data back into AWS, and keeping transformations, retries, logs, and alerts natively inside Databricks Workflows solved reliability cleanly.",
        intuition: [
          "<strong>Debugging flow:</strong> Workflow Run Error &rarr; Driver logs (stack trace) &rarr; Spark UI (Stages/Skew/Executors) &rarr; Custom structured logging utility.",
          "<strong>Tie straight to Resume v6:</strong> Naturally weaves in your <strong>Step Functions &rarr; Databricks Workflows</strong> migration!"
        ],
        codeLang: "",
        code: "",
        trap: "Follow-up: How do you structure Databricks notebooks cleanly? Modularize helper functions, avoid hardcoding secrets (use Secret Scopes), and log step row counts at source vs sink."
      }
    ]
  },
  {
    id: "python",
    week: "Topic 2 · 9 Questions",
    title: "Python Hands-On Coding (Round 2 Interview Q&A)",
    goal: "Exact Round 2 screen-share questions: speak your intuition first so the interviewer sees clean problem-solving, then type O(n) Python.",
    tasks: [
      {
        id: "2.1",
        round: "r2",
        tags: ["python"],
        mins: "4 min",
        title: "Q18. Which Python data structure do you pick (List, Tuple, Set, Dict) and what is the time complexity difference?",
        spoken: "When solving coding problems, picking the right data structure avoids slow nested loops. A List is ordered and mutable, great for sequences like S3 file paths, but checking membership with 'x in my_list' scans sequentially in O(n) time. A Tuple is ordered and immutable, ideal for fixed records like lat-long coordinates. A Set stores unique values with O(1) average hash lookup—great for deduplication or fast ID checks. A Dictionary stores key-value pairs with O(1) hash lookup, which is my go-to tool for counting frequencies, grouping records, and solving Two Sum without O(n^2) nested loops.",
        intuition: [
          "<strong>O(1) vs O(n):</strong> Never use <code>if x in list</code> inside a loop &mdash; convert to a <code>set</code> or <code>dict</code> first!",
          "<strong>Must-know loops:</strong> <code>for x in nums</code>, <code>for i, x in enumerate(nums)</code>, <code>for k, v in d.items()</code>."
        ],
        codeLang: "python",
        code: `paths = ["a.csv", "b.csv"]       # List: ordered, mutable, O(n) search
coord = (28.61, 77.20)           # Tuple: immutable fixed record
seen = {101, 102, 103}           # Set: unique items, O(1) 'if x in seen'
counts = {}
for rx in ["TRX", "NRX", "TRX"]:
    counts[rx] = counts.get(rx, 0) + 1  # Safe O(1) dict frequency`,
        trap: "Can a Python List be a Dictionary key? No! Keys must be immutable/hashable (int, str, tuple)."
      },
      {
        id: "2.2",
        round: "r2",
        tags: ["python"],
        mins: "6 min",
        title: "Q19. Python Coding: Reverse an array in-place and find the Second Largest element WITHOUT built-ins (no sort/reverse).",
        spoken: "To reverse a list without slicing or .reverse(), I use two pointers—left starting at index 0 and right at len(arr) - 1—swapping arr[left] and arr[right] while moving both inward until left >= right, which gives O(n) time and O(1) extra space. To find the second largest without sort() or max(), I track two variables—first and second—initialized to float('-inf'). As I scan each number, if num > first, I push the old first into second and update first = num; else if num > second and num != first, I update second = num.",
        intuition: [
          "<strong>Edge cases to check aloud:</strong> Empty list, fewer than 2 distinct elements (<code>[5, 5, 5]</code>), negative numbers (never initialize to <code>0</code> — always use <code>float('-inf')</code>!).",
          "<strong>Dry Run on [10, 5, 20, 20, 8]:</strong> 10&rarr;first=10 | 5&rarr;sec=5 | 20&rarr;sec=10,first=20 | 20&rarr;skip(==first) | 8&rarr;skip. Result = 10!"
        ],
        codeLang: "python",
        code: `def reverse_in_place(arr):
    l, r = 0, len(arr) - 1
    while l < r:
        arr[l], arr[r] = arr[r], arr[l]
        l += 1
        r -= 1
    return arr

def second_largest(arr):
    if len(arr) < 2:
        return None
    first = second = float("-inf")
    for x in arr:
        if x > first:
            second = first
            first = x
        elif first > x > second:
            second = x
    return None if second == float("-inf") else second`,
        trap: "Why elif first > x > second instead of just x > second? Because duplicates of the max value like [20, 20, 8] must NOT overwrite second with 20!"
      },
      {
        id: "2.3",
        round: "r2",
        tags: ["python"],
        mins: "6 min",
        title: "Q20. Python Coding: Remove duplicates keeping order & Move all zeroes to the end in-place.",
        spoken: "Since a plain Set scrambles insertion order in interview questions, to remove duplicates while keeping order I maintain a seen Set for O(1) lookup plus a result List. I iterate once: if an item isn't in seen, I add it to seen and append it to result. For moving all zeroes to the end in-place without creating a new array, I use a slow write pointer pos = 0. Whenever the fast pointer finds a non-zero number, I swap arr[pos] with arr[i] and increment pos—putting all non-zero elements cleanly at the front in their original order and pushing all zeroes to the back in O(n) time.",
        intuition: [
          "<strong>Dedup Complexity:</strong> O(n) time, O(n) space.",
          "<strong>Move Zeroes Two-Pointer:</strong> Slow pointer marks where next non-zero belongs; fast pointer scans every element."
        ],
        codeLang: "python",
        code: `def dedup_preserve_order(arr):
    seen = set()
    res = []
    for x in arr:
        if x not in seen:
            seen.add(x)
            res.append(x)
    return res

def move_zeroes(arr):
    pos = 0
    for i in range(len(arr)):
        if arr[i] != 0:
            arr[pos], arr[i] = arr[i], arr[pos]
            pos += 1
    return arr`,
        trap: "What if the array has no zeroes at all? Still works safely in O(n), swapping element with itself!"
      },
      {
        id: "2.4",
        round: "r2",
        tags: ["python"],
        mins: "6 min",
        title: "Q21. Python Coding: Two Sum in O(n) using HashMap & Find Missing Number in 1..N.",
        spoken: "The brute-force approach for Two Sum uses two nested loops checking every pair in O(n^2), which interviewers ask us to optimize. Instead, I use a dictionary mapping each seen value to its index. As I loop with enumerate(nums), I compute needed = target - num. Before inserting the current number, I check if needed is already in the dictionary—if yes, I immediately return [seen[needed], i] in O(n) time. For Missing Number from 0..N, I subtract the actual sum of the array from the math formula n * (n + 1) // 2.",
        intuition: [
          "<strong>Why check BEFORE inserting in Two Sum:</strong> So target=6 with num=3 doesn't falsely pair index 0 with itself!",
          "<strong>Two Sum Dry Run [2,7,11,15], target=9:</strong> i=0(2) needs 7 (not found) &rarr; store {2:0} | i=1(7) needs 2 (found at 0!) &rarr; return [0, 1]."
        ],
        codeLang: "python",
        code: `def two_sum(nums, target):
    seen = {}
    for i, x in enumerate(nums):
        need = target - x
        if need in seen:
            return [seen[need], i]
        seen[x] = i
    return []

def missing_number(nums):
    n = len(nums)
    return (n * (n + 1)) // 2 - sum(nums)`,
        trap: "Follow-up: What if nums is unsorted vs sorted? HashMap works unsorted in O(n); if sorted, Two Pointers saves O(n) space!"
      },
      {
        id: "2.5",
        round: "r2",
        tags: ["python"],
        mins: "6 min",
        title: "Q22. Python Coding: Check Anagram, Palindrome (ignoring spaces), and First Non-Repeating character.",
        spoken: "For Anagram check, first I check if lengths match; then rather than sorting in O(n log n), I count characters in one dict—incrementing for string1 and decrementing for string2—and verify all counts equal zero in O(n) time. For Palindrome ignoring case and non-alphanumeric characters, I clean the string and run two pointers from both ends checking mismatch. For First Non-Repeating character, I make two passes: pass one builds a frequency dictionary, and pass two walks the string left-to-right returning the first character with count == 1.",
        intuition: [
          "<strong>Anagram:</strong> If <code>len(a) != len(b)</code> return False immediately; count +/- in one dict.",
          "<strong>First Unique Char:</strong> Preserve original string order in Pass 2 by looping over <code>s</code> (not dictionary keys in older Python)."
        ],
        codeLang: "python",
        code: `def is_anagram(s1, s2):
    if len(s1) != len(s2):
        return False
    cnt = {}
    for c in s1:
        cnt[c] = cnt.get(c, 0) + 1
    for c in s2:
        if cnt.get(c, 0) == 0:
            return False
        cnt[c] -= 1
    return True

def first_unique_char(s):
    freq = {}
    for c in s:
        freq[c] = freq.get(c, 0) + 1
    for i, c in enumerate(s):
        if freq[c] == 1:
            return i, c
    return -1, None`,
        trap: "Wait: What if inputs are 'Listen' and 'Silent'? Clarify if case-sensitive or lowercase first!"
      },
      {
        id: "2.6",
        round: "r2",
        tags: ["python"],
        mins: "4 min",
        title: "Q23. Python Coding: Reverse the order of words in a sentence cleanly without reversing each word's letters.",
        spoken: "When an interviewer asks to reverse words in a string like 'AWS Glue processes S3 files' into 'files S3 processes Glue AWS', using s.split() with no arguments automatically trims leading/trailing spaces and handles multiple consecutive spaces cleanly. Then I reverse that list using two pointers (or slicing [::-1]) and join back with a single space.",
        intuition: [
          "<strong>Difference:</strong> <code>s.split()</code> handles multi-spaces cleanly; <code>s.split(' ')</code> creates empty strings if double spaces exist!",
          "<strong>Complexity:</strong> O(n) time."
        ],
        codeLang: "python",
        code: `def reverse_words(sentence):
    words = sentence.split()
    l, r = 0, len(words) - 1
    while l < r:
        words[l], words[r] = words[r], words[l]
        l += 1
        r -= 1
    return " ".join(words)`,
        trap: "Verify whether punctuation stays attached to words or needs stripping."
      },
      {
        id: "2.7",
        round: "r2",
        tags: ["python", "v6"],
        mins: "5 min",
        title: "Q24. Python Coding: Group & aggregate ETL records (e.g., total amount per doctor_id or status count) from a list of dicts.",
        spoken: "In Data Engineering Round 2 interviews, instead of pure LeetCode puzzles they often give a list of event dictionaries—like sales calls or pipeline transactions—and ask us to aggregate totals per key. I create a totals dictionary, loop through each dictionary record once, extract the key and safely cast missing values with record.get('amount') or 0, accumulate into totals[key], and then find the top N keys if requested—running in clean O(n) time.",
        intuition: [
          "<strong>Always handle None/missing keys:</strong> <code>val = row.get('amount') or 0</code> avoids <code>TypeError</code> when adding <code>None</code>!",
          "<strong>Bonus:</strong> Can return top 3 with <code>sorted(totals.items(), key=lambda x: x[1], reverse=True)[:3]</code>."
        ],
        codeLang: "python",
        code: `events = [
    {"doctor": "D1", "calls": 3},
    {"doctor": "D2", "calls": None},
    {"doctor": "D1", "calls": 2},
]

def sum_calls_by_doctor(rows):
    totals = {}
    for row in rows:
        doc = row.get("doctor")
        if not doc:
            continue
        totals[doc] = totals.get(doc, 0) + (row.get("calls") or 0)
    return totals
# Output: {'D1': 5, 'D2': 0}`,
        trap: "If asked for grouping rows into lists: totals.setdefault(doc, []).append(row)!"
      },
      {
        id: "2.8",
        round: "r2",
        tags: ["python", "v6"],
        mins: "6 min",
        title: "Q25. Python Coding: Flatten a nested API JSON payload (like Viva / Salesforce data) into a flat dict.",
        spoken: "API payloads from SaaS tools like Salesforce or Viva contain nested dictionaries and lists, which we need to flatten before writing relational tables. I write a simple recursive helper flatten_json(obj, prefix='', out=None). If the current value is a dict, I recurse on each key appending 'prefix_key'. If it is a list, I iterate with index or keep leaf values, and at primitive values like string, int, or None I store out[prefix] = obj. Recursion keeps the logic super clean regardless of nesting depth.",
        intuition: [
          "<strong>Say this structure clearly:</strong> &ldquo;Base case = primitive value &rarr; assign to output dict. Recursive case = dict or list &rarr; extend key path with dot or underscore.&rdquo;",
          "<strong>Real tie-in:</strong> Same pattern used when parsing nested JSON responses in AWS Lambda / Glue Python jobs."
        ],
        codeLang: "python",
        code: `def flatten_json(obj, prefix="", out=None):
    if out is None:
        out = {}
    if isinstance(obj, dict):
        for k, v in obj.items():
            new_key = f"{prefix}_{k}" if prefix else str(k)
            flatten_json(v, new_key, out)
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            flatten_json(item, f"{prefix}_{idx}", out)
    else:
        out[prefix] = obj
    return out`,
        trap: "Always remember the mutable default argument pitfall: set out=None and initialize out = {} inside, never out={} in the signature!"
      },
      {
        id: "2.9",
        round: "r2",
        tags: ["python"],
        mins: "6 min",
        title: "Q26. Python Coding: Find longest consecutive failure streak in logs & Merge overlapping time intervals.",
        spoken: "For finding the longest consecutive 'FAIL' streak in job logs, I walk once with two counters: current_streak and max_streak. Every 'FAIL' increments current_streak and updates max_streak = max(max_streak, current_streak); any 'PASS' resets current_streak to 0. For Merge Intervals—like overlapping pipeline windows [[1,3],[2,6],[8,10]]—I sort intervals by start time, start my merged list with the first interval, and compare each next interval's start against the last merged end: if next_start <= last_end, I merge by updating last_end = max(last_end, next_end); otherwise I append the new interval.",
        intuition: [
          "<strong>Two classic medium Round 2 checks:</strong> Streak = O(n) single pass; Merge Intervals = O(n log n) sort by start first!",
          "<strong>Check <= vs <:</strong> Usually touching intervals like [1,4],[4,5] merge when <code>start <= last_end</code>."
        ],
        codeLang: "python",
        code: `def max_fail_streak(logs):
    cur = best = 0
    for status in logs:
        if status == "FAIL":
            cur += 1
            best = max(best, cur)
        else:
            cur = 0
    return best

def merge_intervals(intervals):
    if not intervals:
        return []
    intervals.sort(key=lambda x: x[0])
    merged = [intervals[0]]
    for start, end in intervals[1:]:
        if start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    return merged`,
        trap: "Why must we sort intervals first? Without sorting by start time, overlapping spans further right wouldn't sit adjacent!"
      }
    ]
  },
  {
    id: "sql",
    week: "Topic 3 · 10 Questions",
    title: "SQL, PostgreSQL & Redshift Interview Q&A",
    goal: "Round 1 SQL theory + live Round 2 window-function queries + your real 70% Redshift/PostgreSQL optimization story.",
    tasks: [
      {
        id: "3.1",
        round: "r1",
        tags: [],
        mins: "3 min",
        title: "Q27. What is the logical order of execution of a SQL query?",
        spoken: "Even though we write SELECT first, SQL executes in a completely different logical order. First comes FROM and JOIN to assemble the base dataset; second is WHERE to filter individual rows; third is GROUP BY to collapse rows into groups; fourth is HAVING to filter those aggregated groups; fifth is SELECT (along with Window Functions) to compute output expressions and aliases; sixth is DISTINCT; seventh is ORDER BY; and finally LIMIT/OFFSET caps how many rows return. That exact order explains why we cannot reference a SELECT column alias inside a WHERE clause!",
        intuition: [
          "<strong>Mnemonic:</strong> <strong>F-J-W-G-H-S-D-O-L</strong> (From &rarr; Join &rarr; Where &rarr; Group By &rarr; Having &rarr; Select &rarr; Distinct &rarr; Order By &rarr; Limit).",
          "<strong>Why it's asked:</strong> Explains why <code>WHERE alias = ...</code> fails while <code>ORDER BY alias</code> succeeds."
        ],
        codeLang: "",
        code: "",
        trap: "Follow-up: When do Window Functions run relative to WHERE and GROUP BY? AFTER WHERE and GROUP BY, right inside the SELECT phase!"
      },
      {
        id: "3.2",
        round: "r1",
        tags: [],
        mins: "3 min",
        title: "Q28. What is the difference between WHERE vs HAVING, and UNION vs UNION ALL?",
        spoken: "WHERE filters raw individual rows BEFORE grouping takes place, so you cannot use aggregate functions like SUM() or COUNT() inside WHERE. HAVING filters summarized groups AFTER GROUP BY completes, so aggregate conditions belong there. On UNION vs UNION ALL: UNION combines results from two queries and performs an expensive internal sort/distinct to remove duplicate rows; UNION ALL appends both result sets directly as-is with zero deduplication overhead, making UNION ALL dramatically faster whenever duplicates aren't an issue or don't exist.",
        intuition: [
          "<strong>Best performance habit:</strong> Filter as many rows in <code>WHERE</code> first before <code>GROUP BY</code>, and always default to <code>UNION ALL</code> unless deduplication is explicitly required."
        ],
        codeLang: "",
        code: "",
        trap: "Follow-up: Can we use HAVING without GROUP BY? Yes—it treats the entire table as a single group!"
      },
      {
        id: "3.3",
        round: "r1",
        tags: [],
        mins: "4 min",
        title: "Q29. How do NULLs behave in SQL Joins, COUNT(*), and COALESCE? (Classic JOIN row-count puzzle)",
        spoken: "In SQL, NULL means unknown, so NULL never equals NULL in a regular join condition or WHERE '=' check—it silently drops out unless handled via IS NULL or COALESCE. For example, if Table A has values [1, 1, NULL] and Table B has [1, NULL]: an INNER JOIN outputs 2 rows (two 1s matching one 1; NULLs never match); a LEFT JOIN outputs 3 rows (both 1s match, plus A's NULL kept unmatched); and a FULL OUTER JOIN outputs 4 rows (since B's NULL is also preserved unmatched). Similarly, COUNT(*) counts all rows including NULLs, whereas COUNT(col) ignores NULL values.",
        intuition: [
          "<strong>Classic interview puzzle:</strong> <code>A=[1,1,NULL]</code>, <code>B=[1,NULL]</code> &rarr; INNER=<strong>2</strong>, LEFT=<strong>3</strong>, RIGHT=<strong>2</strong>, FULL=<strong>4</strong>!",
          "<strong>Warning on LEFT JOIN:</strong> Putting a filter on the right table inside <code>WHERE</code> turns a LEFT JOIN into an INNER JOIN—keep right-table filters inside the <code>ON</code> clause!"
        ],
        codeLang: "sql",
        code: `-- Count total vs non-null values + safe divide-by-zero
SELECT
  COUNT(*) AS total_rows,
  COUNT(email) AS non_null_emails,
  COALESCE(amount, 0) / NULLIF(qty, 0) AS unit_price
FROM orders;`,
        trap: "Don't forget NULLIF(qty, 0): dividing by zero crashes pipelines—NULLIF turns 0 into NULL cleanly!"
      },
      {
        id: "3.4",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q30. What is the difference between ROW_NUMBER(), RANK(), and DENSE_RANK()?",
        spoken: "All three assign sequential numbers over a window defined by PARTITION BY and ORDER BY, differing only when ties occur. Consider scores [100, 100, 90]: ROW_NUMBER assigns unique sequential numbers (1, 2, 3)—so it's ideal when we want strictly 1 row per group such as deduplication. RANK gives ties the same rank and skips the next number (1, 1, 3)—just like Olympic medals. DENSE_RANK gives ties the same rank WITHOUT skipping any rank (1, 1, 2)—which makes DENSE_RANK the right choice for Nth-highest salary questions.",
        intuition: [
          "<strong>Scores [100, 100, 90] Cheat Sheet:</strong> <code>ROW_NUMBER</code> &rarr; 1, 2, 3 | <code>RANK</code> &rarr; 1, 1, 3 | <code>DENSE_RANK</code> &rarr; 1, 1, 2.",
          "<strong>Which to pick:</strong> Deduplication &rarr; <code>ROW_NUMBER()</code>. Nth highest salary &rarr; <code>DENSE_RANK()</code>."
        ],
        codeLang: "sql",
        code: `SELECT name, dept_id, salary,
  ROW_NUMBER() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS rn,
  RANK()       OVER (PARTITION BY dept_id ORDER BY salary DESC) AS rnk,
  DENSE_RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS drnk
FROM employees;`,
        trap: "Follow-up: How can we break ties deterministically in ROW_NUMBER()? Add a second column in ORDER BY like updated_at DESC, id DESC."
      },
      {
        id: "3.5",
        round: "r2",
        tags: [],
        mins: "5 min",
        title: "Q31. SQL Coding: Find the 2nd Highest (or Top-N) Salary per Department.",
        spoken: "To find the top 2 or 2nd highest salary per department cleanly, I avoid correlated subqueries and write a CTE using DENSE_RANK() partitioned by department_id and ordered by salary DESC—that way two employees tied at the top both rank 1 and the next highest properly gets rank 2. Then in the outer SELECT I simply filter WHERE drnk = 2 (or <= 3 for Top 3).",
        intuition: [
          "<strong>Why DENSE_RANK not LIMIT 1 OFFSET 1:</strong> LIMIT/OFFSET fails per department AND breaks if two people tie at the top salary!"
        ],
        codeLang: "sql",
        code: `WITH ranked AS (
  SELECT
    emp_id, dept_id, salary,
    DENSE_RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS drnk
  FROM employees
)
SELECT emp_id, dept_id, salary
FROM ranked
WHERE drnk = 2;`,
        trap: "Follow-up: What if there's only 1 salary tier in a department and global 2nd highest needs NULL if missing? Wrap in MAX(salary) or LEFT JOIN."
      },
      {
        id: "3.6",
        round: "r2",
        tags: [],
        mins: "4 min",
        title: "Q32. SQL Coding: Find Employees Earning More Than Their Manager (Self-Join).",
        spoken: "Since both employee and manager records live in the same employees table linked via manager_id pointing to emp_id, I do a Self-Join: alias the table once as e for employee and join it to alias m for manager ON e.manager_id = m.emp_id, and filter WHERE e.salary > m.salary. Using an INNER JOIN also naturally excludes the CEO whose manager_id is NULL.",
        intuition: [
          "<strong>Rule:</strong> Left alias <code>e.manager_id = m.emp_id</code> (never reverse it by mistake!)."
        ],
        codeLang: "sql",
        code: `SELECT e.emp_name AS employee, e.salary AS emp_sal,
       m.emp_name AS manager, m.salary AS mgr_sal
FROM employees e
JOIN employees m ON e.manager_id = m.emp_id
WHERE e.salary > m.salary;`,
        trap: "Follow-up: Show ALL employees even if they have no manager? Use LEFT JOIN instead of INNER JOIN."
      },
      {
        id: "3.7",
        round: "r2",
        tags: ["v6"],
        mins: "5 min",
        title: "Q33. SQL Coding: Find Duplicate Rows and Safely Deduplicate a Production Table.",
        spoken: "First, to inspect duplicates quickly, I GROUP BY the business key and filter HAVING COUNT(*) > 1. Second, to delete duplicates safely while keeping the most recently updated record—or in Redshift where deleting directly by ctid differs from Postgres—I assign ROW_NUMBER() OVER (PARTITION BY business_key ORDER BY updated_at DESC) inside a CTE. Then I either rebuild/swap cleanly using WHERE rn = 1 (which is best in Redshift columnar storage!) or DELETE WHERE rn > 1 using the primary key / ctid in PostgreSQL.",
        intuition: [
          "<strong>Redshift Pro Tip:</strong> Heavy <code>DELETE</code> operations leave ghost tombstones in Redshift requiring <code>VACUUM</code>; rebuilding into a staging table with <code>WHERE rn = 1</code> and swapping via <code>ALTER TABLE RENAME</code> is faster and cleaner!"
        ],
        codeLang: "sql",
        code: `-- 1. Find duplicate keys
SELECT rx_id, COUNT(*) FROM staging_claims GROUP BY rx_id HAVING COUNT(*) > 1;

-- 2. Postgres Safe Dedup Delete (keep newest updated_at)
DELETE FROM staging_claims
WHERE ctid IN (
  SELECT ctid FROM (
    SELECT ctid,
           ROW_NUMBER() OVER (PARTITION BY rx_id ORDER BY updated_at DESC) AS rn
    FROM staging_claims
  ) t WHERE rn > 1
);`,
        trap: "Don't forget ORDER BY updated_at DESC so you keep the newest row instead of accidentally keeping the stale copy!"
      },
      {
        id: "3.8",
        round: "r2",
        tags: [],
        mins: "5 min",
        title: "Q34. SQL Coding: Calculate Month-over-Month Growth using LAG() and a Running Total.",
        spoken: "To calculate Month-over-Month percentage growth, first I aggregate daily transactions into monthly totals inside a CTE. Then I use LAG(monthly_rev) OVER (ORDER BY month_start) to pull the previous month's revenue onto the current row, and divide the difference by NULLIF(prev_rev, 0) to prevent divide-by-zero errors. For a running cumulative total, I use SUM(amount) OVER (ORDER BY txn_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW).",
        intuition: [
          "<strong>Why ROWS BETWEEN vs default RANGE:</strong> Default <code>RANGE</code> lumps identical dates together as one tie block; explicit <code>ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW</code> is deterministic and fast!"
        ],
        codeLang: "sql",
        code: `WITH monthly AS (
  SELECT DATE_TRUNC('month', txn_date) AS m, SUM(amount) AS rev
  FROM sales GROUP BY 1
)
SELECT m, rev,
  LAG(rev) OVER (ORDER BY m) AS prev_rev,
  ROUND((rev - LAG(rev) OVER (ORDER BY m)) * 100.0 / NULLIF(LAG(rev) OVER (ORDER BY m), 0), 2) AS mom_pct,
  SUM(rev) OVER (ORDER BY m ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total
FROM monthly;`,
        trap: "Always remember NULLIF(denominator, 0) in SQL percentage calculations!"
      },
      {
        id: "3.9",
        round: "r1",
        tags: ["v6"],
        mins: "6 min",
        title: "Q35. How did you cut SQL / PL-SQL query runtime by 70% on 100GB+ datasets? (Flagship Story!)",
        spoken: "On our 100GB+ pharma datasets spanning 20+ tables, several legacy PL-SQL stored procedures in PostgreSQL and Redshift were blowing past BI reporting SLAs. I started by running EXPLAIN / EXPLAIN ANALYZE on the worst bottlenecks and found four culprits: row-by-row cursor loops instead of set-based operations, non-sargable functions like YEAR(created_at) disabling index and zone-map pruning, full table truncates instead of incremental watermarks, and misaligned join keys causing Redshift network broadcast/shuffle. I refactored loops into set-based staging joins, rewrote date filters into range predicates, aligned Redshift DISTKEY and SORTKEY, switched to incremental merges, and scheduled ANALYZE and VACUUM—cutting overall query execution runtime by 70%.",
        intuition: [
          "<strong>4 Concrete Fixes to Recite:</strong> (1) Cursor loops &rarr; Set-based staging joins, (2) Non-sargable <code>YEAR(dt)</code> &rarr; <code>dt &gt;= '2026-01-01'</code> range filter, (3) Incremental delta loads instead of full reload, (4) Redshift <code>DISTKEY</code>/<code>SORTKEY</code> + <code>VACUUM/ANALYZE</code>.",
          "<strong>Number to anchor:</strong> <strong>100GB+ datasets, 20+ tables, 70% faster execution</strong>."
        ],
        codeLang: "sql",
        code: `-- BAD (Non-sargable - kills index / Redshift zone maps):
WHERE EXTRACT(YEAR FROM call_date) = 2026

-- GOOD (Sargable - hits B-Tree index / skips Redshift 1MB blocks):
WHERE call_date >= '2026-01-01' AND call_date < '2027-01-01'`,
        trap: "Follow-up: What does 'Sargable' mean? Search ARGument ABLE — keeping the column naked on the left side of '=' or '>=' so the engine can use indexes/zone maps."
      },
      {
        id: "3.10",
        round: "r1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q36. Postgres B-Tree Indexes vs Redshift DISTKEY, SORTKEY, ANALYZE & VACUUM — how do they differ?",
        spoken: "PostgreSQL is an OLTP row-store database that speeds up selective lookups and joins using B-Tree indexes stored alongside tables. Amazon Redshift is a massively parallel columnar MPP warehouse—it does not use traditional indexes at all. Instead, Redshift uses DISTKEY (Distribution Style: KEY, ALL, or EVEN) to co-locate matching join rows onto the exact same compute node slice to prevent network shuffling, and SORTKEY to store min-max Zone Maps per 1 MB block so queries skip 90%+ of irrelevant blocks on range filters. Finally, because Redshift updates/deletes mark old rows without freeing space and stale stats hurt the query planner, we run ANALYZE to refresh statistics and VACUUM to re-sort and reclaim deleted space.",
        intuition: [
          "<strong>Contrast clearly:</strong> Postgres = row-store + B-Tree Indexes. Redshift = columnar MPP + <strong>DISTKEY</strong> (stops shuffle) + <strong>SORTKEY</strong> (Zone Map block skipping) + <strong>ANALYZE/VACUUM</strong>.",
          "<strong>3 DISTSTYLEs:</strong> <code>KEY</code> (join large tables together), <code>ALL</code> (replicate tiny dim tables to all nodes), <code>EVEN</code> (round-robin)."
        ],
        codeLang: "",
        code: "",
        trap: "Why put too many indexes on a Postgres ETL staging table? Slows down bulk INSERTs! Drop/defer indexes during heavy staging loads."
      }
    ]
  }
];
