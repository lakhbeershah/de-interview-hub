// Part 2: Priority-Sorted Question-Wise Data Engineer Interview Hub (v6 + Service-Based DE)
// Topics 4-8: Data Modeling (5 Qs), AWS & Projects (10 Qs), Docker/ECS & Git CI/CD (4 Qs), Kafka Basics (2 Qs), Behavioral & HR (5 Qs) = 26 Qs (Total 75 Qs)

window.PREP_MODULES_PART2 = [
  {
    id: "modeling",
    week: "Topic 4 · 5 Questions",
    title: "Data Modeling, Redshift Medallion & Warehousing Q&A",
    goal: "Medallion layers, Star vs Snowflake Schema, SCD Type 1/2 atomic SQL, Incremental Idempotency, and Fact types.",
    tasks: [
      {
        id: "4.1",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        diagram: "redshift_medallion",
        mins: "4 min",
        title: "Q50. Explain the Medallion Architecture you implemented in Redshift (Staging -> Conformed -> Reporting).",
        spoken: "In our pharma warehouse on Amazon Redshift, data flows cleanly across three Medallion tiers. First is Staging, receiving parallel COPY loads directly from Refined S3 buckets preserving source lineage. Second is Conformed, where stored procedures deduplicate records, apply business rules, and maintain SCD Type 1 and Type 2 history across 20+ core entity tables. Third is Reporting, modeled as a Snowflake Schema with pre-joined business metrics and Tableau-optimized views so executive dashboards stay sub-second and isolated from upstream changes.",
        intuition: [
          "<strong>3 Redshift Tiers:</strong> <strong>Staging</strong> (COPY landing) &rarr; <strong>Conformed</strong> (Dedup + SCD Type 1/2) &rarr; <strong>Reporting</strong> (Snowflake Schema &rarr; Tableau)."
        ],
        codeLang: "sql",
        code: `-- 1. COPY INTO stg_claims FROM 's3://refined/claims/' IAM_ROLE '...' FORMAT AS PARQUET;
-- 2. CALL sp_load_conformed_claims();   -- Dedup + SCD Type 2 history
-- 3. CALL sp_refresh_rpt_sales_star();  -- Reporting layer for Tableau`,
        trap: "Why do final transforms inside Redshift (ELT) after Glue cleans raw files? Redshift MPP SQL excels at complex multi-table relational joins across 20+ warehouse tables!"
      },
      {
        id: "4.2",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q51. Star Schema vs Snowflake Schema — why did you choose Snowflake Schema in your Reporting layer?",
        spoken: "In a Star Schema, one Fact table connects to flat, denormalized Dimension tables—offering minimal joins and simple fast reads at the cost of repeating hierarchy attributes. In a Snowflake Schema, shared dimensions are normalized into sub-dimension hierarchy tables. We picked Snowflake Schema inside our Redshift Reporting layer because pharma hierarchies—doctors linked to hospitals, specialties, and brick territories—share many-to-many lookups across multiple fact tables; normalizing eliminated update anomalies while aligned Redshift DISTKEY and SORTKEY kept Tableau queries fast.",
        intuition: [
          "<strong>Star:</strong> Denormalized dims, fewest joins. <strong>Snowflake:</strong> Normalized sub-dimensions, removes redundant hierarchy anomalies."
        ],
        codeLang: "",
        code: "",
        trap: "Address the BI latency concern proactively: state that aligned Redshift DISTKEY/SORTKEY kept snowflake joins fast for Tableau!"
      },
      {
        id: "4.3",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        diagram: "scd2_timeline",
        mins: "5 min",
        title: "Q52. What is SCD Type 1 vs SCD Type 2? Walk through implementing SCD Type 2 in Redshift / SQL.",
        spoken: "Slowly Changing Dimensions handle how attribute updates get stored. SCD Type 1 overwrites old values directly with zero history—ideal for typo fixes. SCD Type 2 preserves full historical accuracy by inserting a new version row whenever tracked columns change: we expire the previous active row setting is_current = false and end_date = CURRENT_DATE - 1, then insert the updated row with a new surrogate key, is_current = true, and end_date = '9999-12-31' inside an atomic transaction.",
        intuition: [
          "<strong>Hash Optimization:</strong> Compare an <code>MD5</code>/<code>SHA2</code> row hash of tracked attributes instead of chaining 15 <code>OR col != col</code> checks!"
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
        trap: "Always wrap UPDATE + INSERT inside BEGIN ... COMMIT so concurrent BI dashboards never catch a mid-update gap!"
      },
      {
        id: "4.4",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q53. Full Load vs Incremental Load (Watermarking) — How do you guarantee pipeline idempotency?",
        spoken: "Full loads wipe and reload everything each run—only viable for tiny reference dimensions. For 100GB+ datasets we use Incremental Load tracked via a high-watermark column (like updated_at), pulling only delta changes since the last successful commit. To keep pipelines strictly idempotent so re-running any failed date batch produces zero duplicate rows, we wrap a partition DELETE + INSERT (or atomic MERGE) inside a transaction and add a small 1-to-2 day sliding watermark lookback window to absorb late-arriving records safely.",
        intuition: [
          "<strong>Idempotent meaning:</strong> Running the job 1 time or 10 times for the same batch yields the <strong>exact same data without duplicates</strong>."
        ],
        codeLang: "sql",
        code: `BEGIN;
DELETE FROM fact_calls WHERE call_date >= '2026-12-20';
INSERT INTO fact_calls SELECT * FROM stg_calls WHERE call_date >= '2026-12-20';
COMMIT;`,
        trap: "What if Tuesday's upstream API file arrives on Thursday? Sliding lookback catches late-arriving facts cleanly!"
      },
      {
        id: "4.5",
        round: "r1",
        tier: "p3",
        tags: [],
        mins: "4 min",
        title: "Q54. Bonus Modeling: Fact vs Dimension tables, 3 Fact Types & Factless Fact tables?",
        spoken: "Fact tables hold numeric business events (calls, prescriptions, revenue) and foreign keys growing by millions of rows daily; Dimensions store descriptive who/what/where/when context. Three Fact types exist: Transactional (one row per event), Periodic Snapshot (monthly/daily rollups), and Accumulating Snapshot (multi-stage order lifecycle updates). A Factless Fact Table records an intersection event having zero numeric measure—for instance tracking which doctors attended a medical symposium, containing purely dimension foreign keys.",
        intuition: [
          "<strong>Factless Fact example:</strong> Event attendance or student enrollment intersection tables!"
        ],
        codeLang: "",
        code: "",
        trap: "What is a Conformed Dimension? A single shared dimension (like dim_date or dim_doctor) joined cleanly across multiple Fact tables."
      }
    ]
  },
  {
    id: "aws",
    week: "Topic 5 · 10 Questions",
    title: "AWS Stack, Amazon Athena & Resume v6 Projects Q&A",
    goal: "Your flagship Project 1 & Project 2 walk-throughs, OSRM on ECS, Athena S3 cost tuning, S3 lifecycle, Lambda & IAM.",
    tasks: [
      {
        id: "5.1",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        diagram: "aws_project1",
        mins: "6 min",
        title: "Q55. Walk me through Project 1 end-to-end: Multi-source S3 -> Event Alert -> Glue -> Athena -> Lambda COPY -> Redshift -> Tableau.",
        spoken: "In Project 1, multiple vendor and internal pharma feeds drop raw CSV/JSON files into our S3 Raw bucket. An S3 Event Notification automatically fires an operations status email alert and triggers an AWS Glue PySpark ETL job. Inside Glue we enforce explicit schemas, normalize formats, quarantine invalid rows, handle NULLs, and output partitioned Parquet files to our Refined S3 bucket—which analysts and QA engineers also inspect directly via Amazon Athena without loading bad data downstream. Writing into Refined triggers an AWS Lambda function that runs a parallel Redshift COPY command via IAM Role into our Redshift Staging, Conformed, and Snowflake-modeled Reporting layers powering Tableau.",
        intuition: [
          "<strong>Speak the flow cleanly:</strong> Raw S3 &rarr; Event Email + Glue Clean &rarr; Refined Parquet S3 (+ Athena QA) &rarr; Lambda Redshift <code>COPY</code> &rarr; Medallion Layers &rarr; Tableau."
        ],
        codeLang: "sql",
        code: `COPY stg.pharma_claims
FROM 's3://company-refined/claims/dt=2026-12-24/'
IAM_ROLE 'arn:aws:iam::123456789012:role/RedshiftS3ReadRole'
FORMAT AS PARQUET;`,
        trap: "Why COPY via Lambda instead of connecting Glue over JDBC inserts? Redshift COPY reads S3 files across all compute slices in parallel!"
      },
      {
        id: "5.2",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        diagram: "aws_project2",
        mins: "6 min",
        title: "Q56. Walk me through Project 2: Sales Rep Route Optimization (EventBridge -> Viva + Redshift -> OSRM on ECS -> Salesforce).",
        spoken: "My second major project builds daily optimal field schedules for pharma Sales Representatives visiting doctors and hospitals. We run two EventBridge schedules: a full monthly territory optimization pipeline and a daily incremental re-optimization pipeline capturing rep call updates or schedule requests. On trigger, Lambda and AWS Glue extract Dynamic Targeting (DT), doctor opportunities, email interaction data, hospital addresses, and Territory Manager home locations from Redshift and partner Viva feeds. We geocode addresses via AWS Location Service, compute true road drive-time matrices using an OSRM Docker service on Amazon ECS, generate staging/refined matrices, and pass them to a Python Greedy nearest-neighbor + constraint optimization model—pushing final rep visit schedules straight into Salesforce Territory Manager.",
        intuition: [
          "<strong>3 Data Inputs:</strong> Doctor Priority/DT + Hospital/Doctor Addresses + TM Home Address.",
          "<strong>2 Cadences:</strong> Monthly full reset + Daily EventBridge incremental re-optimization."
        ],
        codeLang: "text",
        code: `EventBridge (Monthly + Daily Trigger)
  -> Lambda & SQL pull Redshift + Viva DT / Opportunity Data
  -> Geocode Lat/Long (AWS Location Service)
  -> Road Matrix (OSRM on Amazon ECS Docker)
  -> Glue PySpark Staging/Refined Files -> Python Greedy Model -> Salesforce Schedules`,
        trap: "Why use road driving time from OSRM instead of straight-line GPS distance? Two clinics 3 km apart across a river might take 35 minutes by road!"
      },
      {
        id: "5.3",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q57. Why did you migrate road travel-time calculation from AWS Location Service to OSRM running on Amazon ECS?",
        spoken: "Initially we called AWS Location Service for both geocoding and doctor-to-doctor distance matrices. During full monthly territory optimizations involving thousands of address pairs per rep, AWS Location Service's API throttling limits and per-matrix API costs hit bottlenecks. We kept AWS Location Service strictly for address geocoding and deployed the open-source OSRM routing engine inside Docker containers on Amazon ECS Fargate with regional road networks cached in RAM. Internal ECS routing eliminated external API throttling, lowered monthly AWS costs significantly, and delivered sub-10 millisecond route matrices.",
        intuition: [
          "<strong>Dual impact:</strong> 0 external API rate limits + major AWS routing cost savings via in-VPC OSRM containers on ECS."
        ],
        codeLang: "",
        code: "",
        trap: "How do you refresh OSM road updates? Periodically rebuild the regional OSRM graph image via CI and roll out a zero-downtime ECS task replacement."
      },
      {
        id: "5.4",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q58. How does Amazon Athena work, and how do you query S3 files while keeping Athena costs near zero?",
        spoken: "Amazon Athena is a serverless interactive Trino/Presto SQL engine that queries S3 files in place using schemas in AWS Glue Data Catalog without managing servers or ingesting into Redshift first. Because Athena charges roughly $5 per TB scanned, three habits keep costs minimal: convert JSON/CSV to columnar Snappy-compressed Parquet so Athena scans only needed columns, partition S3 paths by year/month/date and always filter partition keys in WHERE, and never write SELECT * on multi-terabyte buckets.",
        intuition: [
          "<strong>Billing formula:</strong> Strictly <strong>$5 per TB scanned</strong> &rarr; Parquet + Partitioning cuts scanned bytes by <strong>95%+</strong>!"
        ],
        codeLang: "sql",
        code: `SELECT doctor_id, SUM(amount) FROM refined_claims
WHERE year = '2026' AND month = '12' GROUP BY doctor_id;`,
        trap: "How does Athena discover newly dropped daily S3 partition folders? Run MSCK REPAIR TABLE (or configure Glue Crawlers / Partition Projection)."
      },
      {
        id: "5.5",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q59. Explain AWS Glue internals: DPUs, Glue Catalog, DynamicFrame vs Spark DataFrame, and Bookmarks.",
        spoken: "AWS Glue provides serverless Apache Spark billed per DPU (1 standard G.1X worker gives 4 vCPUs and 16 GB RAM). Glue Data Catalog serves as our shared metadata hive so Glue, Athena, and Redshift Spectrum read identical table definitions. Inside Glue PySpark scripts, DynamicFrames handle inconsistent schemaless JSON safely via ResolveChoice, which we convert to native Spark DataFrames with .toDF() for Catalyst optimizations and window joins. Finally, Glue Job Bookmarks track file modification state via transformation_ctx keys so incremental runs skip already processed S3 objects.",
        intuition: [
          "<code>G.1X</code> = 4 vCPU, 16 GB RAM | <code>G.2X</code> = 8 vCPU, 32 GB RAM. Pass unique <code>transformation_ctx</code> strings or Bookmarks fail!"
        ],
        codeLang: "python",
        code: `dyf = glueContext.create_dynamic_frame.from_catalog(database="raw", table_name="claims", transformation_ctx="src_claims")
df = dyf.toDF()`,
        trap: "When to disable Glue Bookmarks? Whenever re-processing modified/overwritten historical files under an existing S3 prefix!"
      },
      {
        id: "5.6",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q60. AWS Lambda vs AWS Glue — When do you choose each, and what are Lambda's hard limits?",
        spoken: "AWS Lambda fits fast event-driven orchestration and small transformations under a few hundred MB—like firing a Redshift COPY trigger when a Refined file lands, validating API webhooks, or invoking EventBridge tasks. Lambda has hard limits of 15 minutes max runtime, 10 GB max memory, and 10 GB ephemeral /tmp space. For distributed multi-GB CSV cleaning, heavy joins, schema validation, or writing partitioned Parquet across S3, I always pick AWS Glue Spark so work scales horizontally with zero 15-minute ceiling.",
        intuition: [
          "<strong>Hard numbers:</strong> Lambda = <strong>15 min timeout</strong>, <strong>10 GB RAM</strong>. Use Redshift Data API so Lambda triggers COPY async without blocking!"
        ],
        codeLang: "",
        code: "",
        trap: "Remember: Never run heavy multi-GB joins inside Lambda Pandas!"
      },
      {
        id: "5.7",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q61. Explain Amazon S3 Storage Classes, Lifecycle Policies & Solving Small Parquet File Bloat.",
        spoken: "We optimize S3 storage billing using Lifecycle Policies matching access patterns: active Refined and Reporting tables stay in S3 Standard; raw landing archives older than 30 days transition automatically to Standard-IA or Intelligent-Tiering; and multi-year compliance archives move to Glacier Instant/Flexible Retrieval before expiration. Separately, if frequent small ingestion batches create thousands of 1 MB S3 files that degrade Athena and Spark listing speed, we schedule a Glue compaction job using coalesce() to rewrite balanced 128 MB to 256 MB Parquet chunks.",
        intuition: [
          "<strong>Ideal S3 Parquet chunk size:</strong> <strong>128 MB – 256 MB</strong> per file."
        ],
        codeLang: "",
        code: "",
        trap: "Careful: Moving tiny <128 KB objects into Standard-IA triggers minimum object-size charges (billed as 128 KB)!"
      },
      {
        id: "5.8",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q62. How do you monitor pipelines and enforce Data Governance (CloudWatch, SNS, DLQ, IAM, Quarantine)?",
        spoken: "We implement monitoring at both job-health and data-quality tiers. Glue, Lambda, and ECS OSRM emit structured JSON logs with run_id and row counts into Amazon CloudWatch Logs. Metric Alarms paired with EventBridge rules trigger instant Amazon SNS notifications on job crashes or SLA slips, while failed Lambda events automatically land in an SQS Dead Letter Queue for safe replay. On Data Governance, we enforce IAM least-privilege roles without hardcoded keys, SSE-KMS/SSE-S3 encryption, Glue Data Catalog schemas, row-count reconciliation checks, and quarantine S3 prefixes for bad records.",
        intuition: [
          "Matches Accenture JD verbatim: observability + proactive alerting + security governance."
        ],
        codeLang: "",
        code: "",
        trap: "Mention row-count reconciliation (Raw count == Refined count + Quarantine count) as a proactive data quality gate!"
      },
      {
        id: "5.9",
        round: "r2",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q63. Scenario: Your production Glue or Redshift COPY job fails with Access Denied. Walk me through debugging it.",
        spoken: "I check four layers systematically: first verify the executing IAM Role policy (Glue service role or Redshift IAM_ROLE, NOT my personal user!) has BOTH s3:ListBucket on the bucket ARN and s3:GetObject/PutObject on bucket/*; second, if SSE-KMS encrypts the bucket, confirm kms:Decrypt and kms:GenerateDataKey permissions on both the IAM role AND KMS Key Policy; third, inspect S3 Bucket Policies for explicit Deny or VPC endpoint restrictions; and fourth trace exact denied actions inside AWS CloudTrail.",
        intuition: [
          "Classic bug: Giving <code>s3:GetObject</code> on <code>bucket/*</code> while forgetting <code>s3:ListBucket</code> on <code>bucket</code>!"
        ],
        codeLang: "",
        code: "",
        trap: "If accessing S3 across AWS accounts, BOTH the source IAM Role policy AND target S3 Bucket Policy must grant permission!"
      },
      {
        id: "5.10",
        round: "r1",
        tier: "p3",
        tags: ["v6"],
        mins: "3 min",
        title: "Q64. FinOps Bonus: What cloud cost optimizations save money across S3, Athena, Glue, ECS & Redshift?",
        spoken: "Across AWS data platforms, huge savings come from converting CSVs to Parquet for Athena (cutting scanned bytes 90%+), disabling unnecessary Glue Bookmarks or right-sizing Glue G.1X DPUs with Auto Scaling instead of over-provisioning workers, moving OSRM distance matrices off pay-per-request Location APIs onto right-sized ECS Fargate containers, auto-pausing or resizing dev Redshift clusters off-hours, and transitioning aging S3 Raw logs via Lifecycle rules.",
        intuition: [
          "Connect every answer directly back to concrete engineering habits (Parquet, ECS OSRM, Glue Auto Scaling, S3 Lifecycle)."
        ],
        codeLang: "",
        code: "",
        trap: "Watch out: Always tag AWS jobs with Project and Env tags so cost spikes surface immediately in Cost Explorer."
      }
    ]
  },
  {
    id: "devops",
    week: "Topic 6 · 4 Questions",
    title: "Docker, Amazon ECS, Git & CI/CD (Accenture JD + v6 Stack)",
    goal: "Answer Accenture JD DevOps questions cleanly using your real Docker-on-ECS OSRM and GitHub Actions experience.",
    tasks: [
      {
        id: "6.1",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q65. How do Docker Containers and Amazon ECS work, and how did you containerize OSRM in Project 2?",
        spoken: "Docker packages application code, system binaries, dependencies, and runtime environment inside an immutable container image defined by a Dockerfile—eliminating 'works on my machine' differences across dev and prod. In my Sales Rep Route Optimization project, instead of managing EC2 servers manually, we packaged the OSRM C++ routing engine and regional road network files into a Docker image pushed to Amazon ECR and deployed on Amazon ECS Fargate. ECS manages container scheduling, health checks, auto-scaling behind an internal load balancer, and CloudWatch log streaming automatically.",
        intuition: [
          "<strong>Docker Image vs Container:</strong> Image = read-only blueprint/snapshot; Container = running live instance of that image.",
          "<strong>ECS Fargate advantage:</strong> Serverless container runtime with zero EC2 patching!"
        ],
        codeLang: "text",
        code: `Dockerfile -> docker build -> Push to Amazon ECR -> Amazon ECS Service runs OSRM Tasks -> Internal API Endpoint`,
        trap: "Difference between ECS and Kubernetes (EKS)? ECS is AWS-native, zero control-plane fees, super simple for AWS pipelines; Kubernetes (EKS) adds multi-cloud orchestration & pods/helm at higher operational complexity."
      },
      {
        id: "6.2",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q66. Explain CI/CD pipelines using GitHub Actions (or GitLab CI) for Data Engineering deployments.",
        spoken: "CI/CD automates testing and safe deployment so manual zip-uploads never break production. Using GitHub Actions YAML workflows, whenever code hits a Pull Request against main, the CI job automatically runs Python syntax checks, pytest unit tests on sample DataFrames, SQL lint rules, and checksum validations—just like the SHA-256 verification CI checks I automated in my Hello App Store workflow and production repos. Once approved and merged into main, the CD stage deploys validated scripts cleanly to S3/Glue or updates container images cleanly without manual downtime.",
        intuition: [
          "<strong>CI (Continuous Integration):</strong> Automated lint + unit tests on every PR.",
          "<strong>CD (Continuous Deployment):</strong> Automated artifact packaging & deployment upon merge."
        ],
        codeLang: "text",
        code: `# .github/workflows/ci.yml flow:
on: [pull_request] -> setup-python -> pytest unit tests -> flake8/lint
on: push(main)    -> aws s3 cp glue_jobs/ s3://prod-scripts/ (or ECR build)`,
        trap: "Never store AWS secret keys in YAML workflows—use GitHub OIDC role federation or Encrypted Repository Secrets!"
      },
      {
        id: "6.3",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "3 min",
        title: "Q67. Explain your Git branching strategy, Pull Requests, and git merge vs git rebase.",
        spoken: "We follow a clean feature-branch Git workflow: main always stays deployable production code. Developers cut short-lived feature/ or fix/ branches off main, push small focused commits, and open Pull Requests requiring at least one peer review and passing CI tests before merging. On git merge vs git rebase: git merge joins branch histories with a merge commit preserving exact branching timestamps, whereas git rebase replays your feature commits cleanly on top of the latest main creating a linear commit history—great for keeping local feature branches clean before raising a PR, though we never rebase shared public branches.",
        intuition: [
          "<strong>Golden Rule:</strong> Never <code>git push --force</code> or rebase shared branches other teammates already pulled!"
        ],
        codeLang: "",
        code: "",
        trap: "What if a hotfix breaks prod after merge? Use git revert <commit> safely (creates a counter-commit without rewriting shared history!)."
      },
      {
        id: "6.4",
        round: "r1",
        tier: "p3",
        tags: ["v6"],
        mins: "3 min",
        title: "Q68. Bonus Service-Based Consulting: Agile Sprint workflow & handling changing stakeholder requirements?",
        spoken: "We work in 2-week Agile Scrum sprints tracked via Jira—breaking epics like route optimization or table migrations into small testable stories with clear acceptance criteria and definition of done. If pharma business stakeholders request last-minute schema or logic changes mid-sprint, I assess impact on existing sprint SLAs first: if small and additive I keep schemas backward-compatible (e.g., nullable columns); if large, I communicate trade-offs transparently with the Product Owner to prioritize or schedule cleanly into the next sprint without risking production stability.",
        intuition: [
          "Service-based managers (Accenture/Infosys) love candidates who balance flexibility with protecting sprint SLA & prod stability!"
        ],
        codeLang: "",
        code: "",
        trap: "Never silently absorb massive unestimated scope without flagging timeline impact to your lead/PO."
      }
    ]
  },
  {
    id: "kafka",
    week: "Topic 7 · 2 Questions",
    title: "Apache Kafka Basics (Accenture JD Good-to-Have)",
    goal: "Crystal-clear Kafka fundamentals (Brokers, Topics, Partitions, Offsets, Consumer Groups, Ordering) without overclaiming.",
    tasks: [
      {
        id: "7.1",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        diagram: "kafka_arch",
        mins: "4 min",
        title: "Q69. Explain Apache Kafka basics: Broker, Topic, Partition, Offset, Producer, and Consumer Group.",
        spoken: "Apache Kafka is a distributed event-streaming platform decoupling producers from consumers reliably at scale. Events go into named feeds called Topics, split into ordered append-only Partitions distributed across Kafka Broker servers. Each record inside a Partition carries a sequential integer ID called an Offset. Producers publish records—optionally passing a partition key—while Consumers scale cleanly via Consumer Groups, where each Partition can be consumed by strictly one Consumer instance inside a given group.",
        intuition: [
          "<strong>Scaling Rule:</strong> 4 Partitions + 5 Consumers inside 1 Consumer Group leaves <strong>1 Consumer completely idle</strong>!"
        ],
        codeLang: "text",
        code: `Topic ("rx_events", 3 Partitions):
  P0 [0][1][2] -> Consumer 1 (Group Analytics)
  P1 [0][1]    -> Consumer 2 (Group Analytics)
  P2 [0][1][2] -> Consumer 3 (Group Analytics)`,
        trap: "How do two independent services (e.g., Billing + Analytics) both read every message? Put them in TWO different Consumer Groups!"
      },
      {
        id: "7.2",
        round: "r1",
        tier: "p3",
        tags: ["v6"],
        mins: "4 min",
        title: "Q70. How does Kafka guarantee message ordering, replication durability & manage consumer lag?",
        spoken: "Kafka guarantees strict message ordering ONLY within a single Partition—not across a multi-partition Topic globally. So if events for a given doctor_id or order_id must arrive strictly in sequence, the Producer uses that ID as the partition key so identical keys always hash into the same Partition. Durability uses Partition Replication across Brokers (Replication Factor 3 with In-Sync Replicas / ISR) plus acks=all, while messages remain retained on disk for configured windows like 7 days regardless of consumption. If consumer lag rises, we increase partitions/consumers up to partition count or optimize downstream batch writes.",
        intuition: [
          "<strong>Per-Partition Ordering</strong> (via Partition Key) + <strong>Replication Factor / ISR / acks=all</strong> = Zero data loss."
        ],
        codeLang: "",
        code: "",
        trap: "Does Kafka erase a message once read? No—retention keeps logs on disk until the retention time/size limit expires!"
      }
    ]
  },
  {
    id: "behavioral",
    week: "Topic 8 · 5 Questions",
    title: "Behavioral, STAR Stories, Hello App Store & HR Scripts",
    goal: "Your 90s Intro, Project & Leadership STAR stories, Hello App Store, and HR/Education BGV scripts (100% v6).",
    tasks: [
      {
        id: "8.1",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "5 min",
        title: "Q71. Tell me about yourself and walk me through your 5+ years of Data Engineering experience.",
        spoken: "I am Lakhbeer Shah, a Data Engineer with 5+ years of hands-on experience designing scalable ETL/ELT pipelines, cloud warehouses, and data modeling solutions primarily on AWS, Python, SQL, and PySpark. Currently I focus on pharma data engineering—most notably building an event-driven ingestion platform across S3, AWS Glue, Amazon Athena, Lambda, and Amazon Redshift Medallion layers powering Tableau, alongside a Sales Rep Route Optimization pipeline integrating Redshift, Viva feeds, OSRM on Amazon ECS, and Salesforce. Previously, I optimized complex SQL and PL-SQL queries by 70% on 100GB+ datasets and migrated Product Metrics workflows from Step Functions to Databricks Workflows. Now I am excited to join Accenture to deliver enterprise AWS, PySpark, and Redshift solutions at large client scale.",
        intuition: [
          "<strong>4 Clear Beats (~75 sec):</strong> 5+ YOE Stack &rarr; Project 1 + Project 2 &rarr; 70% Tuning + Databricks Migration &rarr; Why Accenture."
        ],
        codeLang: "",
        code: "",
        trap: "Keep every metric and tool grounded strictly in Resume v6!"
      },
      {
        id: "8.2",
        round: "r1",
        tier: "p1",
        tags: ["v6"],
        mins: "4 min",
        title: "Q72. Tell me about a tough technical challenge or architecture decision using the STAR method.",
        spoken: "Situation: Our Product Metrics pipeline ran on AWS Step Functions polling external sources, and when source tables moved to Databricks Lakehouse, pulling multi-GB increments back hit API payload limits and brittle retry failures. Task: I needed to fix SLA reliability cleanly while reducing maintenance overhead. Action: I benchmarked cross-cloud pull vs native execution, proposed moving workflows directly into Databricks Workflows, refactored steps into modular tasks, added automated retries, and unified job logging. Result: Cross-API limit failures dropped completely, pipelines hit SLAs consistently, and debugging became centralized.",
        intuition: [
          "<strong>3 Ready STAR Examples:</strong> (1) Step Functions &rarr; Databricks Workflows, (2) Location Service &rarr; OSRM on ECS Docker, (3) 70% SQL optimization on 100GB+ tables."
        ],
        codeLang: "",
        code: "",
        trap: "Keep Situation + Task under 20 seconds so Action + Measurable Result shine!"
      },
      {
        id: "8.3",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q73. Walk me through your personal open-source project: Hello App Store (Architecture & Tech).",
        spoken: "Hello App Store is my open-source app distribution store spanning 8 lightweight cross-platform Android TV, Tablet, and Mobile apps inspired by my Clean My TV optimization work. I built Python automation and REST API integrations paired with GitHub Actions CI workflows that enforce SHA-256 checksum integrity on every APK release before publishing. I also built an internal zero-latency Wi-Fi TV remote linking phone and TV cleanly over local network sockets, accessible via the direct link and QR code on my resume.",
        intuition: [
          "Highlights real engineering curiosity: Python, GitHub Actions CI, REST APIs, SHA-256 security integrity, low-latency socket networking."
        ],
        codeLang: "",
        code: "",
        trap: "Keep pitch crisp (~40 sec) and transition smoothly back to your cloud Data Engineering experience."
      },
      {
        id: "8.4",
        round: "r1",
        tier: "p2",
        tags: ["v6"],
        mins: "4 min",
        title: "Q74. How did you mentor junior engineers & explain complex architecture to non-technical stakeholders?",
        spoken: "With 5+ years of experience, I regularly conduct PR reviews for junior engineers across SQL and Glue PySpark—catching non-sargable date filters, unguarded NULLs, duplicate-prone full reloads, and missing Redshift DISTKEY alignments by walking through live EXPLAIN plans together. With non-technical pharma sales managers and business stakeholders, I skip infrastructure jargon and speak in business outcomes—showing how switching to daily OSRM route re-optimization inside Salesforce schedules higher-priority doctor calls within realistic driving hours.",
        intuition: [
          "Directly answers Accenture JD leadership line: 'Coach junior team members & communicate to non-technical stakeholders'."
        ],
        codeLang: "",
        code: "",
        trap: "Always name concrete review points (EXPLAIN plans, sargable predicates, NULL handling)—never vague claims!"
      },
      {
        id: "8.5",
        round: "r1",
        tier: "p3",
        tags: ["v6"],
        mins: "3 min",
        title: "Q75. HR Questions: Notice period, reason for switching, PDM University BGV & relocation?",
        spoken: "After 5+ strong years owning end-to-end pharma pipelines, Redshift modeling, and AWS optimization, I am switching to gain multi-client enterprise scale at a leader like Accenture across modern cloud and Spark architectures. My academic record fulfills full-time 16-year education standards cleanly with my degree from PDM University, Delhi NCR (Full-Time). I am clear on my notice/joining timeline and comfortable collaborating across hybrid enterprise locations.",
        intuition: [
          "Never speak negatively about current employers; highlight PDM University full-time BGV compliance clearly."
        ],
        codeLang: "",
        code: "",
        trap: "Share expected compensation ranges calmly as market-aligned for 5+ YOE AWS/PySpark Data Engineers."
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
