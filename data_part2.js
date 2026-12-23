// Part 2: Priority-Sorted 9-Topic Question-Wise Data Engineer Interview Hub (Q65-Q98)
// Topics 5-9: Data Modeling (5 Qs), AWS & v6 Projects (15 Qs), Docker/CI-CD (4 Qs), Kafka (3 Qs), Behavioral & HR (7 Qs) = 34 Qs (Total 98 Qs)

window.PREP_MODULES_PART2 = [
  {
    id: "modeling",
    week: "Topic 5 · 5 Questions (Q65–Q69)",
    title: "Data Modeling, Redshift Medallion & Warehousing Q&A",
    goal: "Medallion layers, Star vs Snowflake Schema, SCD Type 1/2 atomic SQL, Incremental Idempotency, and Fact types.",
    tasks: [
      {
        id: "5.1",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        diagram: "redshift_medallion",
        mins: "4 min",
        title: "Q65. Explain the Medallion Architecture you implemented in Redshift (Staging -> Conformed -> Reporting).",
        spoken: "In our pharma warehouse on Amazon Redshift at TCS, data flows cleanly across three Medallion tiers. First is Staging, receiving parallel COPY loads directly from Refined S3 buckets preserving source lineage. Second is Conformed, where stored procedures deduplicate records, apply business rules, and maintain SCD Type 1 and Type 2 history across 20+ core entity tables. Third is Reporting, modeled as a Snowflake Schema with pre-joined business metrics and Tableau-optimized views so executive dashboards stay sub-second and isolated from upstream changes.",
        intuition: [
          "<strong>3 Redshift Tiers:</strong> <strong>Staging</strong> (COPY landing) &rarr; <strong>Conformed</strong> (Dedup + SCD Type 1/2) &rarr; <strong>Reporting</strong> (Snowflake Schema &rarr; Tableau)."
        ],
        codeLang: "sql",
        code: `-- 1. COPY INTO stg_claims FROM 's3://refined/claims/' IAM_ROLE '...' FORMAT AS PARQUET;
-- 2. CALL sp_load_conformed_claims();   -- Dedup + SCD Type 2 history
-- 3. CALL sp_refresh_rpt_sales_star();  -- Reporting layer for Tableau`,
        trap: "Why run final transforms inside Redshift (ELT) after Glue cleans raw files? Redshift MPP SQL excels at complex multi-table relational joins across 20+ warehouse tables!"
      },
      {
        id: "5.2",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q66. Star Schema vs Snowflake Schema — why did you choose Snowflake Schema in your Reporting layer?",
        spoken: "In a Star Schema, one Fact table connects to flat, denormalized Dimension tables—offering minimal joins and fast simple reads at the cost of repeating hierarchy attributes. In a Snowflake Schema, shared dimensions normalize into sub-dimension hierarchy tables. We picked Snowflake Schema inside our Redshift Reporting layer because pharma hierarchies—doctors linked to hospitals, specialties, and brick territories—share many-to-many lookups across multiple fact tables; normalizing eliminated update anomalies while aligned Redshift DISTKEY and SORTKEY kept Tableau queries fast.",
        intuition: [
          "<strong>Star:</strong> Denormalized dims, fewest joins. <strong>Snowflake:</strong> Normalized sub-dimensions, avoids redundant hierarchy update anomalies."
        ],
        codeLang: "",
        code: "",
        trap: "Address BI join latency proactively: mention aligned Redshift DISTKEY/SORTKEY kept snowflake joins fast for Tableau!"
      },
      {
        id: "5.3",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        diagram: "scd2_timeline",
        mins: "5 min",
        title: "Q67. What is SCD Type 1 vs SCD Type 2? Walk through implementing SCD Type 2 in Redshift / SQL.",
        spoken: "Slowly Changing Dimensions govern how dimension updates get stored. SCD Type 1 overwrites old values directly with zero history—ideal for typo fixes. SCD Type 2 preserves full historical accuracy by inserting a new version row whenever tracked columns change: we expire the previous active row setting is_current = false and end_date = CURRENT_DATE - 1, then insert the updated row with a new surrogate key, is_current = true, and end_date = '9999-12-31' inside an atomic transaction.",
        intuition: [
          "Compare an <code>MD5</code>/<code>SHA2</code> hash of tracked columns instead of chaining 15 <code>OR col != col</code> comparisons!"
        ],
        codeLang: "sql",
        code: `BEGIN TRANSACTION;
UPDATE dim_doctor d SET end_date = CURRENT_DATE - 1, is_current = FALSE
FROM stg_doctor s WHERE d.doctor_id = s.doctor_id AND d.is_current = TRUE AND d.row_hash <> s.row_hash;

INSERT INTO dim_doctor (doctor_id, territory, row_hash, start_date, end_date, is_current)
SELECT s.doctor_id, s.territory, s.row_hash, CURRENT_DATE, '9999-12-31', TRUE
FROM stg_doctor s LEFT JOIN dim_doctor d ON s.doctor_id = d.doctor_id AND d.is_current = TRUE
WHERE d.doctor_id IS NULL OR d.row_hash <> s.row_hash;
COMMIT;`,
        trap: "Always wrap UPDATE + INSERT inside BEGIN ... COMMIT so concurrent dashboards never catch a mid-update gap!"
      },
      {
        id: "5.4",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q68. Full Load vs Incremental Load (Watermarking) — How do you guarantee pipeline idempotency?",
        spoken: "Full loads wipe and reload everything each run—only viable for tiny reference dimensions. For 100GB+ datasets we use Incremental Load tracked via a high-watermark column like updated_at, pulling only delta changes since the last successful commit. To keep pipelines strictly idempotent so re-running any failed date batch produces zero duplicates, we wrap a partition DELETE + INSERT (or atomic MERGE) inside a transaction and add a small 1-to-2 day sliding lookback window to catch late-arriving records safely.",
        intuition: [
          "<strong>Idempotent meaning:</strong> Running the job 1 time or 10 times for the same batch yields the exact same data without duplicates."
        ],
        codeLang: "sql",
        code: `BEGIN;
DELETE FROM fact_calls WHERE call_date >= '2026-12-20';
INSERT INTO fact_calls SELECT * FROM stg_calls WHERE call_date >= '2026-12-20';
COMMIT;`,
        trap: "What if Tuesday's upstream API file arrives on Thursday? Sliding lookback catches late-arriving facts cleanly!"
      },
      {
        id: "5.5",
        round: "r1",
        tier: "p3",
        tags: [],
        mins: "4 min",
        title: "Q69. Bonus Modeling: Fact vs Dimension tables, 3 Fact Types & Factless Fact tables?",
        spoken: "Fact tables hold numeric business events (calls, claims, sales) and foreign keys growing by millions of rows daily; Dimensions store descriptive who/what/where/when context. Three Fact types exist: Transactional (one row per event), Periodic Snapshot (monthly/daily rollups), and Accumulating Snapshot (lifecycle stage milestones). A Factless Fact Table records an intersection event having zero numeric measure—for instance tracking which doctors attended a symposium.",
        intuition: [
          "Conformed Dimension = shared dimension (like <code>dim_date</code> or <code>dim_doctor</code>) joined consistently across multiple Fact tables."
        ],
        codeLang: "",
        code: "",
        trap: "Keep Factless Fact examples concrete (event attendance or student enrollment intersections)!"
      }
    ]
  },
  {
    id: "aws",
    week: "Topic 6 · 15 Questions (Q70–Q84)",
    title: "AWS Services & Resume v6 Projects (Project 1 & 2 Grouped)",
    goal: "Project 1 deep-dives together -> Project 2 deep-dives together -> Core AWS Stack (Athena, Glue, Lambda, S3, IAM, FinOps).",
    tasks: [
      {
        id: "6.1",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        diagram: "aws_project1",
        mins: "6 min",
        title: "Q70. [Project 1] Walk me through Project 1 end-to-end: Raw S3 -> Glue -> Athena -> Lambda COPY -> Redshift -> Tableau.",
        spoken: "In Project 1 (2021–2025 for our pharma client at TCS), multiple upstream feeds drop raw CSV/JSON files into our S3 Raw bucket. An S3 Event Notification automatically sends an operations email alert and triggers an AWS Glue ETL job. Inside Glue we enforce explicit schemas, normalize formats, quarantine invalid rows, handle NULLs, and write partitioned Parquet files into S3 Refined—which analysts and QA teams also query directly via Amazon Athena without loading bad data downstream. That Refined write triggers an AWS Lambda function running a parallel Redshift COPY command via IAM Role into our Redshift Staging, Conformed, and Snowflake-modeled Reporting layers powering Tableau KPI reports.",
        intuition: [
          "<strong>Project 1 Chain:</strong> Raw S3 &rarr; Email + Glue Clean &rarr; Refined Parquet S3 (+ Athena QA) &rarr; Lambda Redshift <code>COPY</code> &rarr; Medallion Layers &rarr; Tableau."
        ],
        codeLang: "sql",
        code: `COPY stg.pharma_claims
FROM 's3://company-refined/claims/dt=2026-12-24/'
IAM_ROLE 'arn:aws:iam::123456789012:role/RedshiftS3ReadRole'
FORMAT AS PARQUET;`,
        trap: "Always connect Athena cleanly: Athena enabled instant S3 QA before downstream Redshift loads!"
      },
      {
        id: "6.2",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "4 min",
        title: "Q71. [Project 1 & 2 Scale] Exact Data Volume (GB), Row Counts, File Formats & Table Count across both projects?",
        spoken: "In Project 1, cumulative warehouse footprint is 100GB+ across 20+ core tables—spanning raw, staging, conformed history, and Snowflake reporting schemas. Daily incremental drops range from ~500 MB to 3 GB per batch across incoming CSV/JSON feeds (~2 to 8 million rows daily), compressed roughly 4x into Snappy Parquet (128–256 MB chunks) in S3 Refined. In Project 2 (Sales Rep Route Optimization), monthly snapshots run smaller (~5 to 15 GB across Veeva call history, DT scores, and ~50K–100K HCP/hospital nodes), while hourly/incremental territory updates run under 50–200 MB—making the bottleneck N-by-N driving matrix calculation via OSRM on ECS rather than petabyte storage.",
        intuition: [
          "<strong>Project 1:</strong> Warehouse scale (`100GB+`, `20+ tables`, `0.5–3 GB/day`). <strong>Project 2:</strong> Compute/Graph matrix scale (`5–15 GB` monthly, `<200 MB` hourly)."
        ],
        codeLang: "",
        code: "",
        trap: "Stay grounded strictly at 100GB+ scale matching v6—realistic numbers build instant interviewer trust!"
      },
      {
        id: "6.3",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "4 min",
        title: "Q72. [Project 1] Why trigger Lambda Redshift COPY instead of having Glue write via JDBC?",
        spoken: "Connecting Glue over JDBC forces Spark executors to push serialized writes over limited connections, overloading Redshift's leader node and making retries fragile. Instead, Glue stays stateless writing clean Parquet to S3 Refined—giving analysts ad-hoc Athena querying AND a replayable Lake layer. That S3 event triggers AWS Lambda calling the asynchronous Redshift Data API (execute_statement) to issue a parallel Redshift COPY across every compute slice simultaneously without locking Glue DPUs or hitting Lambda's 15-minute ceiling.",
        intuition: [
          "<strong>Asynchronous Data API:</strong> Lambda dispatches Redshift <code>COPY</code> in &lt;1 sec without waiting idly inside Lambda timeout!"
        ],
        codeLang: "",
        code: "",
        trap: "If asked how Lambda avoids 15-min timeout during large COPY: Redshift Data API executes asynchronously!"
      },
      {
        id: "6.4",
        round: "r2",
        tier: "p2",
        tags: ["v6", "v6_grill"],
        mins: "4 min",
        title: "Q73. [Project 1] Did Tableau run Live or Extracts on Redshift Reporting, and how did dashboards stay fast?",
        spoken: "For heavy executive Pharma KPI dashboards sliced across 20+ tables, Tableau used scheduled Extracts refreshed right after our Conformed-to-Reporting stored procedures completed—delivering sub-second UX without slamming warehouse CPU. For operational drill-down views needing daily freshness, Tableau used Live connections aimed strictly at pre-aggregated Reporting Snowflake views backed by Redshift Short Query Acceleration (SQA), SORTKEY date pruning, and co-located DISTKEYs.",
        intuition: [
          "Never point Live BI tools directly at raw/staging schemas!"
        ],
        codeLang: "",
        code: "",
        trap: "Coordinate Tableau Extract schedules after Redshift ETL status completion checks so reports never show stale partial numbers!"
      },
      {
        id: "6.5",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        diagram: "aws_project2",
        mins: "6 min",
        title: "Q74. [Project 2] Walk me through Sales Rep Route Optimization (EventBridge -> Veeva + Redshift -> OSRM ECS -> Salesforce).",
        spoken: "My second project builds daily optimal visit routes for pharma field Sales Representatives visiting doctors and hospitals. EventBridge runs both a monthly full refresh and hourly/incremental re-optimization pipelines whenever reps log schedule updates. On trigger, Lambda and SQL extract Dynamic Targeting (DT), Opportunity, email/call history, hospital addresses, and Territory Manager home locations from Redshift and Veeva feeds. We geocode addresses with Amazon Location Service, query an in-VPC OSRM Docker container on Amazon ECS for road drive-time matrices, tune Glue PySpark (partitioning, caching, broadcast joins) feeding a Greedy optimization model, and sync finalized schedules back into Salesforce Territory Manager.",
        intuition: [
          "<strong>3 Data Inputs:</strong> DT Priority/Opportunity + Doctor/Hospital Addresses + TM Home Address (from Redshift &amp; Veeva)."
        ],
        codeLang: "text",
        code: `EventBridge (Monthly + Hourly/Incremental Trigger)
  -> Lambda & SQL pull Redshift + Veeva DT / Opportunity / Call History
  -> Geocode Lat/Long (Amazon Location Service)
  -> Road Matrix (OSRM Docker on Amazon ECS)
  -> Glue PySpark Staging/Refined Files -> Python Greedy Model -> Salesforce Territory Manager`,
        trap: "Explain why road travel time beats straight-line Haversine distance (highways, traffic arteries, bridges matter!)."
      },
      {
        id: "6.6",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "4 min",
        title: "Q75. [Project 2] Why migrate road matrices from Amazon Location Service to OSRM Docker on Amazon ECS?",
        spoken: "Initially we used Amazon Location Service for both address geocoding and doctor-pair route matrices. During monthly territory optimizations requiring thousands of address combinations per rep, Amazon Location's API throttling limits and per-matrix request pricing became a bottleneck. Keeping Location Service strictly for geocoding, we deployed open-source OSRM inside Docker containers on Amazon ECS Fargate with regional OpenStreetMap road graphs loaded in RAM—removing external API limits completely, cutting costs, and computing matrices inside milliseconds.",
        intuition: [
          "Eliminated external API throttling + cut recurring AWS matrix request costs!"
        ],
        codeLang: "",
        code: "",
        trap: "How do you refresh OSM road updates? Periodically rebuild the regional OSRM graph image via CI and roll out a zero-downtime ECS replacement."
      },
      {
        id: "6.7",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "5 min",
        title: "Q76. [Project 2] How do Veeva inputs, incremental/hourly EventBridge jobs & Salesforce TM sync stay safe?",
        spoken: "Veeva feeds and Redshift schemas supply pharma call touches, HCP consent/email history, Dynamic Targeting (DT), and Opportunity tiers. Every month EventBridge recalculates all territories globally; throughout the month hourly/incremental runs process ONLY modified territory slices whenever reps submit overrides or schedule requests—enforcing state/lock checks so an hourly run never overlaps a monthly baseline job—and upsert cleanly into Salesforce Territory Manager via external composite keys so schedules never duplicate.",
        intuition: [
          "Hourly jobs scope to <strong>changed territory IDs only</strong> + use a lock flag against overlapping runs!"
        ],
        codeLang: "",
        code: "",
        trap: "Using upsert external keys in Salesforce prevents duplicate visit events cleanly!"
      },
      {
        id: "6.8",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "4 min",
        title: "Q77. Resume Cost Proof: How exactly did you achieve 20% runtime & AWS cost reduction?",
        spoken: "Our ~20% AWS runtime and cost savings came from four targeted optimizations: first, Glue 3.0/4.0 Auto Scaling with right-sized G.1X workers and explicit schemas instead of inferSchema=True; second, partitioning and compacting S3 Refined into Snappy Parquet cutting Athena scan costs by 90%+; third, migrating road matrix lookups off per-request Amazon Location Matrix APIs onto an in-VPC ECS Fargate OSRM container; and fourth, S3 Lifecycle rules moving aged Raw drops to Standard-IA and Glacier.",
        intuition: [
          "4 direct billing savings: Glue DPU-hrs + Athena TB scanned + Location API matrix calls + S3 Lifecycle storage!"
        ],
        codeLang: "",
        code: "",
        trap: "Always tie savings percentages directly to concrete AWS billing dimensions!"
      },
      {
        id: "6.9",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q78. How does Amazon Athena query S3 files directly while keeping costs near zero?",
        spoken: "Amazon Athena is a serverless Trino/Presto engine querying S3 files directly via the Glue Data Catalog without managing servers or loading Redshift first. Because Athena bills $5 per TB scanned, converting JSON/CSV into Snappy-compressed columnar Parquet, partitioning folders by year/month/date filtered in WHERE, and avoiding SELECT * drops scanned data and cost by over 95%.",
        intuition: [
          "<code>$5 per TB scanned</code> &rarr; Columnar Parquet + Date Partitioning + No <code>SELECT *</code>."
        ],
        codeLang: "sql",
        code: `SELECT doctor_id, SUM(amount) FROM refined_claims
WHERE year = '2026' AND month = '12' GROUP BY doctor_id;`,
        trap: "Discover new S3 date folders cleanly with MSCK REPAIR TABLE (or Glue Crawler / Partition Projection)."
      },
      {
        id: "6.10",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "4 min",
        title: "Q79. AWS Glue Spec & Internals: Glue 3.0/4.0, Worker Types (G.1X/G.2X), Auto Scaling & Bookmarks.",
        spoken: "We ran AWS Glue 3.0 and 4.0 (Spark 3.3+, Python 3) using G.1X workers (1 DPU = 4 vCPU, 16 GB RAM)—5 to 10 workers on daily 1–3 GB increments (~4–8 mins), scaling dynamically with Glue Auto Scaling up to 15–20 G.1X workers (or G.2X for heavy shuffle backfills). Glue Data Catalog shares table metadata seamlessly across Glue, Athena, and Redshift Spectrum. Inside scripts, we use DynamicFrames for messy raw resolution, convert via .toDF() for Spark Catalyst optimization, and pair transformation_ctx keys with Glue Job Bookmarks for incremental S3 state tracking.",
        intuition: [
          "<code>G.1X</code> (4 vCPU, 16 GB) vs <code>G.2X</code> (8 vCPU, 32 GB) + Glue Auto Scaling!"
        ],
        codeLang: "python",
        code: `dyf = glueContext.create_dynamic_frame.from_catalog(database="raw", table_name="claims", transformation_ctx="src_claims")
df = dyf.toDF()`,
        trap: "Disable Glue Job Bookmarks cleanly if re-reading modified historical files under an existing S3 prefix!"
      },
      {
        id: "6.11",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q80. AWS Lambda vs AWS Glue — When do you choose each, and what are Lambda's hard limits?",
        spoken: "AWS Lambda fits event-driven orchestration and lightweight transforms under a few hundred MB—like firing a Redshift Data API COPY trigger or REST API webhooks—within hard ceilings of 15 minutes runtime, 10 GB RAM, and 10 GB /tmp disk. For distributed multi-GB cleaning, schema enforcement, heavy joins, or Parquet compaction across S3, I always pick AWS Glue Spark.",
        intuition: [
          "Lambda ceiling: <strong>15 min</strong> timeout, <strong>10 GB RAM</strong>. Distributed multi-GB ETL &rarr; <strong>Glue</strong>."
        ],
        codeLang: "",
        code: "",
        trap: "Never write multi-GB dataframe joins inside AWS Lambda Pandas!"
      },
      {
        id: "6.12",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q81. Amazon S3 Storage Classes, Lifecycle Policies & Small Parquet File Compaction.",
        spoken: "Active Refined/Reporting datasets reside in S3 Standard; Raw landing drops transition via Lifecycle Policies to Standard-IA or Intelligent-Tiering after 30–60 days and Glacier Retrieval for long archival. Whenever small frequent micro-batches generate thousands of tiny 1 MB S3 files slowing Athena/Spark file listing, a scheduled Glue compaction job rewrites balanced 128–256 MB Parquet files via coalesce().",
        intuition: [
          "Target S3 Parquet file size: <strong>128 MB to 256 MB</strong>."
        ],
        codeLang: "",
        code: "",
        trap: "Do not transition tiny <128 KB objects into Standard-IA—minimum 128 KB object billing increases cost!"
      },
      {
        id: "6.13",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q82. How do you design Monitoring, Alerting & Data Governance in AWS (CloudWatch, SNS, DLQ, IAM)?",
        spoken: "Glue, Lambda, and ECS OSRM emit structured JSON logs (run_id, counts) to Amazon CloudWatch Logs. Metric Alarms + EventBridge notify our team instantly via Amazon SNS on SLA breaches or job crashes, while failed Lambda events route to SQS Dead Letter Queues for replay. For Governance we enforce IAM least-privilege roles, SSE-KMS encryption, Glue Catalog schemas, row-count reconciliation checks, and quarantine prefixes.",
        intuition: [
          "Reconcile <code>Raw count == Refined count + Quarantine count</code> on every batch!"
        ],
        codeLang: "",
        code: "",
        trap: "Matches Accenture JD reliability + security governance verbatim!"
      },
      {
        id: "6.14",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q83. Scenario: Your production Glue or Redshift COPY job fails with Access Denied — How do you debug?",
        spoken: "I check four layers systematically: confirm the executing IAM Role (Glue role or Redshift IAM_ROLE, NOT my user!) grants BOTH s3:ListBucket on bucket ARN and s3:GetObject/PutObject on bucket/*; check KMS Key Policy kms:Decrypt permissions if bucket uses SSE-KMS; inspect S3 Bucket Policies for explicit Denies or VPC endpoint locks; and trace exact AccessDenied events inside CloudTrail.",
        intuition: [
          "Classic bug: granting <code>bucket/*</code> GetObject while missing <code>bucket</code> ListBucket!"
        ],
        codeLang: "",
        code: "",
        trap: "For cross-account S3 reads, BOTH IAM Role policy AND destination Bucket Policy must grant access!"
      },
      {
        id: "6.15",
        round: "r1",
        tier: "p3",
        tags: ["v6"],
        mins: "3 min",
        title: "Q84. FinOps Bonus: Cloud cost guardrails across S3, Athena, Glue, ECS, Databricks & Redshift?",
        spoken: "Use ephemeral Job Compute clusters (not All-Purpose) on Databricks, Glue G.1X Auto Scaling, Parquet partitioning for Athena, auto-scaling/on-demand ECS OSRM containers, Redshift WLM/pause-resume on non-prod clusters, and Cost Explorer resource tagging (Project, Env).",
        intuition: [
          "Always enforce Project/Env AWS tags to pinpoint cost anomalies fast!"
        ],
        codeLang: "",
        code: "",
        trap: "Right-size non-prod dev Redshift & Databricks clusters aggressively!"
      }
    ]
  },
  {
    id: "devops",
    week: "Topic 7 · 4 Questions (Q85–Q88)",
    title: "Docker, Amazon ECS, Git & CI/CD (Accenture JD + v6)",
    goal: "Defend Accenture's DevOps skill requirement using your real Docker-on-ECS OSRM and GitHub Actions / CodePipeline work.",
    tasks: [
      {
        id: "7.1",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q85. How do Docker Containers and Amazon ECS work, and how did you deploy OSRM in Project 2?",
        spoken: "Docker bundles code, dependencies, and OS binaries into a portable container image defined by a Dockerfile so dev and prod behave identically. In Project 2, instead of managing raw EC2 boxes, we built a Docker image embedding OSRM + regional OpenStreetMap graphs, pushed it to Amazon ECR, and ran it serverless on Amazon ECS Fargate with internal load balancing, health checks, and CloudWatch log streaming.",
        intuition: [
          "Image = read-only snapshot; Container = running live process; ECS Fargate = zero-server AWS orchestration."
        ],
        codeLang: "text",
        code: `Dockerfile -> docker build -> Amazon ECR -> ECS Fargate Service (OSRM API)`,
        trap: "ECS vs EKS? ECS is AWS-native with zero control-plane cost and quick pipeline setup; EKS brings Kubernetes multi-cloud portability with extra management overhead."
      },
      {
        id: "7.2",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q86. Explain CI/CD pipelines with GitHub Actions & AWS CodePipeline for Data Engineering.",
        spoken: "CI/CD automates quality gates and safe promotions so manual uploads never break production. On Pull Requests, GitHub Actions YAML workflows run Python syntax validation, pytest unit tests, SQL lint checks, and SHA-256 verification (like my Hello App Store sync pipeline); upon merge to main, AWS CodePipeline / GitHub Actions packages and deploys verified ETL scripts to S3/Glue and ECS images cleanly.",
        intuition: [
          "Never embed static AWS Access Keys in CI configs—use OIDC role federation or Encrypted Secrets!"
        ],
        codeLang: "text",
        code: `on: [pull_request] -> pytest unit tests + SQL lint
on: push(main)    -> AWS CodePipeline / Actions deploys scripts -> Prod S3/ECR`,
        trap: "Distinguish CI (automated test on PR) vs CD (automated artifact deployment on merge)."
      },
      {
        id: "7.3",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "3 min",
        title: "Q87. Explain Git branching strategy, Pull Requests, and git merge vs git rebase.",
        spoken: "Main always stays deployable production code. Engineers work on short-lived feature/ or bugfix/ branches, open Pull Requests requiring CI passes and peer review, and merge cleanly. git merge retains explicit branching history via merge commits, whereas git rebase replays commits neatly atop latest main for a linear commit log—useful locally before opening a PR, never on shared main branches.",
        intuition: [
          "Golden rule: Never force-push or rebase shared public branches!"
        ],
        codeLang: "",
        code: "",
        trap: "If a merged PR breaks prod, roll back safely with git revert <commit>!"
      },
      {
        id: "7.4",
        round: "r1",
        tier: "p3",
        tags: ["v6"],
        mins: "3 min",
        title: "Q88. Service-Based Consulting: Agile Scrum Sprints (Jira) & Handling Changing Requirements?",
        spoken: "At TCS we run 2-week Jira Scrum sprints splitting data pipelines into tested stories with strict Definition of Done. If stakeholders request schema changes mid-sprint, I check backward compatibility and SLA risk first: minor nullable additions fit cleanly, whereas major scope shifts are surfaced with impact tradeoffs to leads/PO to re-prioritize transparently without breaking prod stability.",
        intuition: [
          "Accenture consulting leads value clear SLA tradeoffs over blind yes-saying that crashes Friday prod!"
        ],
        codeLang: "",
        code: "",
        trap: "Always confirm regression impact on downstream Tableau dashboards when altering schemas!"
      }
    ]
  },
  {
    id: "kafka",
    week: "Topic 8 · 3 Questions (Q89–Q91)",
    title: "Apache Kafka Basics (Accenture JD Good-to-Have)",
    goal: "Complete Kafka fundamentals: Architecture -> Delivery Guarantees & DLQ -> Ordering & Consumer Lag.",
    tasks: [
      {
        id: "8.1",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        diagram: "kafka_arch",
        mins: "4 min",
        title: "Q89. Explain Apache Kafka basics: Broker, Topic, Partition, Offset, Producer & Consumer Group.",
        spoken: "Apache Kafka is a distributed, fault-tolerant event streaming platform decoupling producers from consumers. Producers publish records into named feeds called Topics split across append-only ordered Partitions hosted on Brokers, where every message receives an immutable sequential Offset. Consumers subscribe inside a Consumer Group, and Kafka assigns each Partition strictly to one Consumer inside a group for parallel throughput.",
        intuition: [
          "1 Partition &rarr; max 1 Consumer per Group (4 partitions + 5 consumers = <strong>1 idle consumer</strong>)!"
        ],
        codeLang: "text",
        code: `Topic ("rx_events", 3 Partitions):
  P0 [0][1][2] -> Consumer 1 (Group A)
  P1 [0][1]    -> Consumer 2 (Group A)
  P2 [0][1][2] -> Consumer 3 (Group A)`,
        trap: "Put Audit and Analytics in TWO distinct Consumer Groups so both read all events independently!"
      },
      {
        id: "8.2",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q90. Kafka Delivery Guarantees (At-Most-Once, At-Least-Once, Exactly-Once) & Dead Letter Queues?",
        spoken: "Three delivery semantics exist in Kafka: At-Most-Once commits offsets before processing—zero duplicates, but crashes can lose messages. At-Least-Once (most common default) commits offsets AFTER processing cleanly—zero data loss, though retries after a crash can redeliver a message requiring idempotent target upserts. Exactly-Once combines idempotent Producers (enable.idempotence=true) and transactional commits for atomic stream processing. And when poisoned/corrupt messages block consumers repeatedly, we route bad payloads to a separate Dead Letter Queue (DLQ) topic rather than halting the entire pipeline.",
        intuition: [
          "Default real-world combo: <strong>At-Least-Once + Idempotent Delta/Redshift Upsert + DLQ for poison records</strong>!"
        ],
        codeLang: "",
        code: "",
        trap: "What happens without a DLQ when one malformed JSON hits a consumer? The consumer crash-loops infinitely on the same offset!"
      },
      {
        id: "8.3",
        round: "r1",
        tier: "p3",
        tags: ["v6"],
        mins: "4 min",
        title: "Q91. How does Kafka guarantee Message Ordering, Replication Durability & Manage Consumer Lag?",
        spoken: "Kafka guarantees strict ordering ONLY within a single Partition—so passing entity keys like doctor_id or order_id ensures related events hash into the same Partition in order. Durability uses Replication Factor = 3 across Brokers with In-Sync Replicas (ISR) and acks=all while retaining logs on disk for 7 days. If Consumer Lag grows, scale consumer workers up to Partition count or tune batch size.",
        intuition: [
          "Ordering = Per-Partition via key; Retention = time/size based (consumers replay offsets anytime!)."
        ],
        codeLang: "",
        code: "",
        trap: "Does Kafka erase a record once consumed? No—retention deletes based on configured TTL/size!"
      }
    ]
  },
  {
    id: "behavioral",
    week: "Topic 9 · 7 Questions (Q92–Q98)",
    title: "Behavioral, STAR, TCS SLAs & Hello App Store (v6)",
    goal: "Your 90s TCS Intro, STAR Challenges, ServiceNow SLAs, Mentoring/KT, Hello App Store Rest/SHA-256, & Immediate Joiner HR.",
    tasks: [
      {
        id: "9.1",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "5 min",
        title: "Q92. Tell me about yourself and walk me through your 5+ years at TCS.",
        spoken: "I am Lakhbeer Shah, a Databricks Certified Data Engineer with 5+ years at Tata Consultancy Services (TCS) designing cloud ETL/ELT pipelines, S3/Parquet lakes, and warehouses on AWS, Python, SQL/PL-SQL, and PySpark. Across our pharma accounts, I spent 4 years architecting an event-driven ingestion platform across S3, AWS Glue, Athena, Lambda COPY, and a 3-tier Redshift Medallion warehouse in Snowflake Schema powering Tableau—cutting SQL query runtimes by 70% on 100GB+ datasets and trimming AWS costs by 20%. More recently I built a Sales Rep Route Optimization pipeline integrating Redshift, Veeva feeds, OSRM on Amazon ECS, and Salesforce, alongside migrating Product Metrics into Databricks Workflows. As an immediate joiner, I am excited to deliver enterprise cloud data solutions at Accenture.",
        intuition: [
          "<strong>4 Clear Beats (~75s):</strong> TCS 5+ YOE + Databricks Cert &rarr; Project 1 (70% tuning, 100GB+) &rarr; Project 2 (OSRM ECS + Databricks) &rarr; Immediate Joiner."
        ],
        codeLang: "",
        code: "",
        trap: "Keep every tool & number strictly matching Resume v6!"
      },
      {
        id: "9.2",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q93. Tell me about a tough technical challenge or architecture decision (STAR Method).",
        spoken: "Situation: Our Product Metrics pipeline ran on AWS Step Functions polling external sources; once source tables moved to Databricks Lakehouse, pulling multi-GB increments back hit API payload limits and brittle retries. Task: I needed reliable SLA delivery without brittle polling glue. Action: I evaluated cross-cloud pull vs native compute, led moving workflows directly into Databricks Workflows, modularized tasks with retries and unified logging. Result: Cross-API limit failures disappeared, SLAs held consistently, and troubleshooting centralized.",
        intuition: [
          "<strong>3 Ready STARs:</strong> Step Functions &rarr; Databricks Workflows | Location Service &rarr; OSRM ECS | 70% SQL Tuning on 100GB+."
        ],
        codeLang: "",
        code: "",
        trap: "Keep Situation + Task crisp (<20s) so Action + Impact shine!"
      },
      {
        id: "9.3",
        round: "r1",
        tier: "p1",
        tags: ["v6", "v6_grill"],
        mins: "4 min",
        title: "Q94. v6 Grill: Explain your ServiceNow SLA ownership, KT onboarding docs & Jira Agile delivery at TCS?",
        spoken: "At TCS our pharma warehouse ran under tight ServiceNow SLAs so Tableau reports stayed ready before US/EU business opens. When P1/P2 ServiceNow incidents fired from schema drift, delayed vendor drops, or Redshift lock contention, I triaged CloudWatch Logs and Redshift STL/SVL lock views to apply fixes and clean idempotent reruns inside SLA windows. I also authored onboarding docs and led KT sessions alongside Jira sprint ceremonies so junior engineers adopted SQL/Glue review standards quickly.",
        intuition: [
          "Defends 3 resume leadership bullets at once: <strong>ServiceNow SLAs</strong>, <strong>KT &amp; Mentoring</strong>, <strong>Jira Agile</strong>."
        ],
        codeLang: "",
        code: "",
        trap: "Always mention concrete debugging views (CloudWatch Logs + Redshift STV_LOCKS / STL_ERROR)!"
      },
      {
        id: "9.4",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q95. How did you mentor junior engineers & communicate architecture to non-technical stakeholders?",
        spoken: "I mentor junior engineers through SQL and Glue PySpark PR reviews—catching non-sargable dates, unguarded NULLs, duplicate reloads, and missing Redshift DISTKEYs via EXPLAIN plans. With non-technical pharma commercial stakeholders, I translate pipeline architecture directly into business results—like showing how hourly OSRM re-optimization fits higher-priority doctor visits inside sales rep driving hours.",
        intuition: [
          "Directly answers Accenture JD leadership line!"
        ],
        codeLang: "",
        code: "",
        trap: "Always name 2 specific review defects caught cleanly!"
      },
      {
        id: "9.5",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q96. Walk me through your personal project: Hello App Store (CleanYourTV base, 8 apps, QR Remote).",
        spoken: "Hello App Store is my open-source distribution platform (lakhbeershah.github.io/hello-app-store) hosting 8 lightweight apps built on my CleanYourTV base across Android TV, tablets, and phones with zero ads or tracking. Users install directly via browser link or QR code, and it pairs phones cleanly with TVs over an ultra-low-latency persistent wireless socket remote.",
        intuition: [
          "Shows real product engineering pride & ownership outside daily work (~35s crisp pitch)!"
        ],
        codeLang: "",
        code: "",
        trap: "Keep focus clean (~40s) then steer conversation smoothly back to cloud Data Engineering."
      },
      {
        id: "9.6",
        round: "r1",
        tier: "p2",
        tags: ["v6", "v6_grill"],
        mins: "4 min",
        title: "Q97. v6 Grill: How does Hello App Store's Python + GitHub Actions REST API & SHA-256 sync work cleanly?",
        spoken: "Instead of paying for a cloud backend database, I built a GitOps catalog pipeline: a scheduled GitHub Actions cron workflow executes a Python script calling upstream GitHub REST APIs across all 8 app repos, inspects release metadata, validates binary APK SHA-256 checksums for integrity, generates a clean apps.json manifest, and syncs to GitHub Pages—essentially a lightweight serverless JSON ETL pipeline with automated quality gating.",
        intuition: [
          "Frames a personal app store cleanly as an automated REST API + SHA-256 data-quality GitOps pipeline!"
        ],
        codeLang: "",
        code: "",
        trap: "Why SHA-256 verification? Prevents corrupted or tampered binaries from syncing automatically."
      },
      {
        id: "9.7",
        round: "r1",
        tier: "p3",
        tags: ["v6"],
        mins: "3 min",
        title: "Q98. HR Questions: Immediate Joiner, TCS switch rationale, PDM University 16-Yr BGV & relocation?",
        spoken: "After 5+ rewarding years at TCS owning end-to-end pharma pipelines, Redshift warehousing, and AWS optimization, I am switching for multi-client enterprise Databricks & Spark consulting scale at Accenture. I meet 16-year full-time academic verification (B.Tech CSE, PDM University Delhi NCR, 2017–2021) alongside Databricks Certified DE Associate (2026) and Salesforce AI Associate (2024). I am currently an Immediate Joiner based in Delhi and open to relocate.",
        intuition: [
          "Confirm exact v6 facts: Immediate Joiner, Full-Time 16-yr B.Tech PDM University, Open to Relocate."
        ],
        codeLang: "",
        code: "",
        trap: "Share expected compensation ranges calmly as market-aligned for 5+ YOE AWS/Databricks DEs."
      }
    ]
  }
];

window.V6_QUICK_SPECS = [
  { label: "Role & Company", value: "TCS Systems Engineer (Oct 2021–Present · 5+ YOE) · Immediate Joiner" },
  { label: "Data Scale", value: "100GB+ pharma datasets · 20+ tables · ~0.5–3 GB daily incremental" },
  { label: "Redshift Specs", value: "PG 8.0.2 engine · RA3 (ra3.xlplus, 2–4 nodes) · WLM + SQA · DISTKEY/SORTKEY" },
  { label: "Databricks & Unity", value: "Databricks DE Assoc (2026) · Unity Catalog (3-level) · Delta ACID · Auto Loader" },
  { label: "Glue & ECS", value: "Glue 3.0/4.0 · G.1X (5–10 daily, up to 20 Auto Scale) · ECS OSRM Docker" },
  { label: "Top Metrics & Edu", value: "70% SQL Tuning · 20% Cost Savings · B.Tech PDM Univ (Full-Time 16 Yrs)" }
];

window.V6_STORIES = [
  {
    title: "Story 1: Flagship 70% SQL / PL-SQL Query Optimization (TCS Pharma)",
    meta: "100GB+ Datasets · 20+ Tables · PostgreSQL / PL-SQL · Redshift ra3.xlplus · Snowflake Schema",
    points: [
      "Problem: Legacy batch stored procedures on 100GB+ pharma datasets across 20+ tables ran slowly, threatening ServiceNow/BI reporting SLAs.",
      "Action: Analyzed EXPLAIN plans; replaced cursor loops with set-based staging joins, converted non-sargable dates to range predicates, aligned Redshift DISTKEY/SORTKEY + WLM queues, switched full truncates to incremental merges, and scheduled ANALYZE/VACUUM.",
      "Result: Cut SQL query execution runtime by 70% with reliable SCD Type 1 & 2 history."
    ]
  },
  {
    title: "Story 2: Project 1 — Event-Driven AWS ETL & Redshift Medallion (2021–2025, 4 Yrs)",
    meta: "S3 · Glue 3.0/4.0 (G.1X) · Athena · Lambda (Data API COPY) · Redshift · Tableau",
    points: [
      "Flow: Multi-source CSV/JSON ingestion (~0.5–3 GB/day) into S3 Raw -> Email alert + Glue cleaning/null handling -> S3 Refined Snappy Parquet + Athena ad-hoc querying -> Lambda async Redshift COPY.",
      "Modeling: 3 Redshift Medallion layers (Staging -> Conformed -> Reporting) in Snowflake Schema + Tableau Extracts/SQA Live views."
    ]
  },
  {
    title: "Story 3: Project 2 — Sales Rep Route Optimization (2025–Present, 1 Yr)",
    meta: "EventBridge · Glue PySpark · Lambda · Redshift · Location Service · ECS OSRM · Veeva · Salesforce",
    points: [
      "Flow: Monthly full + hourly/incremental EventBridge jobs pull Veeva CRM feeds + Redshift DT, Opportunity & TM home addresses (~5–15 GB monthly, <200 MB hourly territory slices).",
      "Tech Fix: Geocoded via AWS Location Service, moved heavy road distance matrices to in-VPC OSRM Docker on Amazon ECS to remove API limits, tuned Glue PySpark (caching, partitioning, broadcast), pushed schedules to Salesforce Territory Manager."
    ]
  },
  {
    title: "Story 4: Databricks Workflows Migration, Unity Catalog & 20% Cost Savings",
    meta: "Databricks Certified DE Associate (2026) · Workflows · Unity Catalog · Delta Lake · Auto Loader",
    points: [
      "Migration: Moved high-volume Product Metrics orchestration from AWS Step Functions into Databricks Workflows, co-locating compute near source tables with Job Compute, Photon & Secret Scopes.",
      "Governance & Cost: Unity Catalog 3-level namespace + Storage Credentials + Glue G.1X Auto Scaling + Parquet Athena scans + ECS OSRM + S3 Lifecycle delivered 20% runtime/cost reduction."
    ]
  },
  {
    title: "Story 5: Hello App Store Personal Project & TCS Leadership / ServiceNow SLAs",
    meta: "CleanYourTV Base · Python + GitHub Actions REST Sync · SHA-256 · QR Remote · Mentoring & KT",
    points: [
      "Hello App Store: 8 lightweight apps (Android TV/Tablet/Phone) synced via scheduled Python + GitHub Actions REST API with SHA-256 integrity checks & ultra-low-latency Wi-Fi remote.",
      "Leadership: Mentored junior engineers (KT sessions, SQL/Glue PR reviews), managed ServiceNow incident SLAs, and led Jira Agile delivery with onsite/non-tech stakeholders."
    ]
  }
];
