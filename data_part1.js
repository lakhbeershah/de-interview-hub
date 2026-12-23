// Modules 1 - 3: Python Zero-to-Round-2, SQL Core & Queries, Data Modeling & Redshift
// 100% aligned strictly to Resume v6 & Accenture ATCI-5785027

window.PREP_MODULES_PART1 = [
  {
    id: "m1",
    week: "Week 1 · Module 1",
    title: "Python Zero-to-Round-2 (Arrays, Strings, Dicts & JSON)",
    goal: "Fix the exact Round 2 failure gap: read, dry-run, and write clean Python array, string, dict, and JSON solutions from scratch—without watching 1-hour videos.",
    tasks: [
      {
        id: "1.1",
        round: "r2",
        tags: ["python"],
        mins: "20 min",
        title: "1.1 Python Data Structures Survival Kit (List vs Tuple vs Set vs Dict)",
        spoken: "I use Lists for ordered collections like S3 file paths, Tuples for fixed immutable records, Sets for O(1) duplicate or ID membership checks, and Dictionaries as hash maps for O(1) key-value lookups like deduplication or counting.",
        intuition: [
          "<strong>Why interviews start here:</strong> Round 2 tests if you pick a <code>Set</code>/<code>Dict</code> (instant lookup, O(1)) instead of nested <code>for</code> loops over a <code>List</code> (slow, O(n²)).",
          "<strong>4 must-know loops:</strong> <code>for x in nums</code> (values), <code>for i in range(len(nums))</code> (indexes), <code>for i, x in enumerate(nums)</code> (both index + value), <code>for k, v in d.items()</code> (dict keys + values).",
          "<strong>Dry run tip:</strong> Always initialize variables cleanly before the loop (e.g., <code>seen = set()</code> or <code>counts = {}</code>) and check empty-list edge case <code>if not nums: return ...</code>."
        ],
        codeLang: "Python",
        code: `# 4 Core Structures + Essential Operations
paths = ["a.csv", "b.csv"]      # List: ordered, mutable, O(n) lookup
coord = (28.61, 77.20)          # Tuple: ordered, immutable, faster
seen_ids = {101, 102, 103}      # Set: unique items, O(1) 'if x in seen_ids'
counts = {"TRX": 5, "NRX": 2}   # Dict: O(1) key lookup

# Safe dict counting pattern (never throws KeyError!)
rx_list = ["TRX", "NRX", "TRX"]
freq = {}
for item in rx_list:
    freq[item] = freq.get(item, 0) + 1
# Trace: 'TRX'->1 | 'NRX'->1 | 'TRX'->2  => {'TRX': 2, 'NRX': 1}`,
        trap: "Interviewer Trap: 'List vs Set lookup complexity?' Answer: List 'x in arr' scans sequentially in O(n), whereas Set/Dict hashes the key for O(1) average lookup."
      },
      {
        id: "1.2",
        round: "r2",
        tags: ["python"],
        mins: "20 min",
        title: "1.2 Array Basics: Reverse, Max/Min & Second Largest (No Built-ins!)",
        spoken: "To find the second largest number in one O(n) pass without sorting, I maintain two variables—first and second initialized to negative infinity—and update both carefully while skipping duplicates equal to first.",
        intuition: [
          "<strong>Why interviewers ask this:</strong> Accenture Round 2 specifically asks array logic <em>without</em> built-in shortcuts like <code>.sort()</code>, <code>max()</code>, or <code>[::-1]</code>.",
          "<strong>Step-by-step trace on <code>[10, 45, 23, 45, 8]</code>:</strong>",
          "• Start: <code>first = -inf, second = -inf</code>",
          "• <code>x = 10</code>: 10 > first -> <code>second = -inf, first = 10</code>",
          "• <code>x = 45</code>: 45 > first -> <code>second = 10, first = 45</code>",
          "• <code>x = 23</code>: 45 > 23 > 10 -> <code>second = 23</code>",
          "• <code>x = 45</code>: skipped because <code>x != first</code> check prevents duplicate overwrite!",
          "• <code>x = 8</code>: ignored -> Result = <code>23</code> (1 pass, O(n) time, O(1) space)."
        ],
        codeLang: "Python",
        code: `def reverse_list(arr):
    left, right = 0, len(arr) - 1
    while left < right:
        arr[left], arr[right] = arr[right], arr[left]
        left += 1
        right -= 1
    return arr

def second_largest(nums):
    first = second = float("-inf")
    for x in nums:
        if x > first:
            second = first
            first = x
        elif first > x > second:
            second = x
    return None if second == float("-inf") else second

# Test: second_largest([10, 45, 23, 45, 8]) -> 23`,
        trap: "Interviewer Trap: What if all elements are equal like [5, 5, 5]? Because we check 'second == float(\"-inf\")', our code safely returns None instead of crashing or returning 5."
      },
      {
        id: "1.3",
        round: "r2",
        tags: ["python"],
        mins: "20 min",
        title: "1.3 Array Two-Pointer: Remove Duplicates (Keep Order) & Move Zeroes",
        spoken: "To remove duplicates while preserving original order, I track seen values in a Set and append only unseen items in O(n). To move zeroes to the end in-place, I keep a write pointer 'pos' and swap every non-zero element forward.",
        intuition: [
          "<strong>Never use <code>list(set(nums))</code></strong> when interviewers ask to remove duplicates—a Python <code>set</code> scrambles the original order!",
          "<strong>Move Zeroes dry run on <code>[0, 1, 0, 3, 12]</code>:</strong>",
          "• <code>pos = 0</code> (next slot for a non-zero number)",
          "• <code>i=0 (0)</code>: zero -> skip, <code>pos=0</code>",
          "• <code>i=1 (1)</code>: non-zero -> swap idx 0 & 1 -> <code>[1, 0, 0, 3, 12]</code>, <code>pos=1</code>",
          "• <code>i=2 (0)</code>: zero -> skip, <code>pos=1</code>",
          "• <code>i=3 (3)</code>: swap idx 1 & 3 -> <code>[1, 3, 0, 0, 12]</code>, <code>pos=2</code>",
          "• <code>i=4 (12)</code>: swap idx 2 & 4 -> <code>[1, 3, 12, 0, 0]</code>, <code>pos=3</code>."
        ],
        codeLang: "Python",
        code: `def dedup_preserve_order(nums):
    seen = set()
    res = []
    for x in nums:
        if x not in seen:
            seen.add(x)
            res.append(x)
    return res

def move_zeroes(nums):
    pos = 0
    for i in range(len(nums)):
        if nums[i] != 0:
            nums[pos], nums[i] = nums[i], nums[pos]
            pos += 1
    return nums

# Example: move_zeroes([0, 1, 0, 3, 12]) -> [1, 3, 12, 0, 0]`,
        trap: "Interviewer Trap: Swapping nums[pos], nums[i] handles single-element [5] cleanly and avoids creating an extra array (O(1) space)."
      },
      {
        id: "1.4",
        round: "r2",
        tags: ["python"],
        mins: "20 min",
        title: "1.4 HashMap Classic: Two Sum (O(n)) & Missing Number in 1..N",
        spoken: "Instead of checking all pairs in O(n²), for Two Sum I store each seen number and its index in a dictionary, then check if 'target - current' already exists in O(1). For Missing Number from 1 to N, I subtract the actual sum from N*(N+1)//2.",
        intuition: [
          "<strong>Two Sum dry run on <code>nums = [2, 7, 11, 15], target = 9</code>:</strong>",
          "• Start: <code>seen = {}</code>",
          "• <code>i=0, x=2</code>: need <code>9 - 2 = 7</code>. Is 7 in <code>seen</code>? No -> store <code>seen[2] = 0</code>.",
          "• <code>i=1, x=7</code>: need <code>9 - 7 = 2</code>. Is 2 in <code>seen</code>? YES (index 0)! Return <code>[0, 1]</code>.",
          "<strong>Missing Number trace on <code>[1, 2, 4, 5]</code> (N = 5):</strong>",
          "• Expected sum = <code>5 * 6 // 2 = 15</code>; Actual sum = <code>12</code> -> Missing = <code>15 - 12 = 3</code>."
        ],
        codeLang: "Python",
        code: `def two_sum(nums, target):
    seen = {}  # value -> index
    for i, x in enumerate(nums):
        need = target - x
        if need in seen:
            return [seen[need], i]
        seen[x] = i
    return []

def missing_number(nums):
    n = len(nums) + 1
    expected = n * (n + 1) // 2
    return expected - sum(nums)

# two_sum([2, 7, 11, 15], 9) -> [0, 1]
# missing_number([1, 2, 4, 5]) -> 3`,
        trap: "Interviewer Trap: Why not sort first for Two Sum? Sorting changes original element indices AND takes O(n log n); dictionary keeps original indices in O(n)."
      },
      {
        id: "1.5",
        round: "r2",
        tags: ["python"],
        mins: "20 min",
        title: "1.5 String Patterns: Palindrome, Anagram, Reverse Words & First Unique Char",
        spoken: "For palindromes I compare characters using left and right pointers ignoring non-alphanumerics; for anagrams and first unique characters I use a character frequency dictionary in O(n).",
        intuition: [
          "<strong>All 4 string questions reuse just 2 tricks:</strong> (1) Two pointers from both ends (`left < right`), (2) Dictionary frequency count (`freq[ch] = freq.get(ch, 0) + 1`).",
          "<strong>First non-repeating char trace on <code>'swiss'</code>:</strong>",
          "• Pass 1 (build counts): <code>{'s': 3, 'w': 1, 'i': 1}</code>",
          "• Pass 2 (left to right): <code>'s'</code> has count 3, <code>'w'</code> has count 1 -> immediately return <code>'w'</code>!"
        ],
        codeLang: "Python",
        code: `def is_palindrome(s):
    s = "".join(ch.lower() for ch in s if ch.isalnum())
    l, r = 0, len(s) - 1
    while l < r:
        if s[l] != s[r]:
            return False
        l += 1; r -= 1
    return True

def is_anagram(a, b):
    if len(a) != len(b):
        return False
    cnt = {}
    for ch in a: cnt[ch] = cnt.get(ch, 0) + 1
    for ch in b:
        if cnt.get(ch, 0) == 0: return False
        cnt[ch] -= 1
    return True

def first_unique_char(s):
    cnt = {}
    for ch in s: cnt[ch] = cnt.get(ch, 0) + 1
    for i, ch in enumerate(s):
        if cnt[ch] == 1:
            return ch
    return None

def reverse_words(sentence):
    words = sentence.split()  # splits on whitespace & trims extra spaces
    return " ".join(words[::-1])`,
        trap: "Interviewer Trap: In reverse_words, using sentence.split(' ') fails on multiple spaces! Always use sentence.split() with no argument."
      },
      {
        id: "1.6",
        round: "r2",
        tags: ["python"],
        mins: "25 min",
        title: "1.6 Data Engineer Python: Flatten Nested JSON, Group Records & Dedup Dicts",
        spoken: "In ETL Python scripts, I flatten nested JSON using safe .get() defaults so missing keys never crash the job, group records in a dictionary by business key, and deduplicate record lists by keeping the highest updated_at timestamp.",
        intuition: [
          "<strong>Why DE interviews love this:</strong> This mirrors real-world Python scripts (like your Route Optimization Lambda/Glue prep & Hello App Store <code>apps.json</code> parsing!).",
          "<strong>Always use <code>dict.get('key', default)</code></strong> instead of <code>dict['key']</code>—API payloads frequently omit optional fields!"
        ],
        codeLang: "Python",
        code: `# 1. Flatten nested JSON safely
raw_records = [
    {"id": 1, "rep": {"name": "Amit", "terr": "T1"}, "calls": [10, 20]},
    {"id": 2, "rep": {"name": "Neha"}}  # missing 'terr' & 'calls'
]
flat = []
for r in raw_records:
    rep = r.get("rep", {})
    calls = r.get("calls", [])
    flat.append({
        "id": r.get("id"),
        "rep_name": rep.get("name"),
        "terr": rep.get("terr", "UNKNOWN"),
        "total_calls": sum(calls)
    })

# 2. Deduplicate keeping latest updated_at per id (like SCD1 in Python!)
events = [
    {"id": "D1", "city": "Delhi", "updated_at": "2026-01-01"},
    {"id": "D1", "city": "Noida", "updated_at": "2026-02-01"},
]
latest = {}
for row in events:
    k = row["id"]
    if k not in latest or row["updated_at"] > latest[k]["updated_at"]:
        latest[k] = row
clean_rows = list(latest.values())`,
        trap: "Interviewer Trap: Never write bare 'except: pass' in ETL Python—log the bad record ID/payload and continue or raise cleanly."
      },
      {
        id: "1.7",
        round: "r2",
        tags: ["python"],
        mins: "25 min",
        title: "1.7 Medium Round-2 Drills: Merge Intervals, Sliding Window & Failure Streaks",
        spoken: "For Merge Overlapping Intervals, I sort by start time and either extend the last interval's end or append a new one in O(n log n). For Sliding Window substring or streak alerts, I move two pointers in a single O(n) pass.",
        intuition: [
          "<strong>Merge Intervals dry run on <code>[[1,3], [2,6], [8,10]]</code>:</strong>",
          "• Sorted already -> <code>merged = [[1, 3]]</code>",
          "• Next <code>[2, 6]</code>: <code>2 <= 3</code> (overlaps!) -> update end to <code>max(3, 6) = 6</code> -> <code>[[1, 6]]</code>",
          "• Next <code>[8, 10]</code>: <code>8 > 6</code> (no overlap) -> append -> <code>[[1, 6], [8, 10]]</code>.",
          "<strong>Consecutive Failures:</strong> Reset <code>streak = 0</code> on <code>'SUCCESS'</code>; increment on <code>'FAILED'</code> and return True the moment <code>streak > n</code>."
        ],
        codeLang: "Python",
        code: `def merge_intervals(intervals):
    if not intervals:
        return []
    intervals.sort(key=lambda x: x[0])
    merged = [intervals[0]]
    for start, end in intervals[1:]:
        if start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    return merged

def longest_unique_substr(s):
    last_seen = {}
    left = max_len = 0
    for right, ch in enumerate(s):
        if ch in last_seen and last_seen[ch] >= left:
            left = last_seen[ch] + 1
        last_seen[ch] = right
        max_len = max(max_len, right - left + 1)
    return max_len

def has_n_consecutive_failures(statuses, n):
    streak = 0
    for st in statuses:
        streak = streak + 1 if st == "FAILED" else 0
        if streak >= n:
            return True
    return False`,
        trap: "Interviewer Trap: In longest_unique_substr, why check 'last_seen[ch] >= left'? Because an old occurrence BEFORE the current window left pointer must not jump 'left' backward!"
      }
    ]
  },
  {
    id: "m2",
    week: "Week 2 · Module 2",
    title: "SQL, PostgreSQL & Redshift Query Mastery (Round 1 + Round 2)",
    goal: "Master spoken SQL fundamentals + top 5 live SQL coding patterns tested in 90% of Accenture & Infosys Data Engineer interviews.",
    tasks: [
      {
        id: "2.1",
        round: "r1",
        tags: [],
        mins: "20 min",
        title: "2.1 JOINs (INNER, LEFT, FULL, SELF) & NULL Traps (COALESCE / NULLIF)",
        spoken: "INNER JOIN returns only matching rows from both tables, while LEFT JOIN returns all left rows plus matches from the right with NULL where missing—like listing all Doctors and their calls even if a doctor has zero calls. Since NULL = NULL is never true, I always use IS NULL, COALESCE, NULLIF to prevent divide-by-zero, and LEFT JOIN/NOT EXISTS instead of NOT IN.",
        intuition: [
          "<strong>Pharma Example (easy to remember):</strong> <code>dim_doctor LEFT JOIN fact_calls</code> keeps every doctor—even doctors with <code>NULL</code> calls so sales reps know whom to visit!",
          "<strong>3 Classic NULL Traps:</strong>",
          "• <code>COUNT(*)</code> counts all rows; <code>COUNT(col)</code> skips NULLs.",
          "• <code>WHERE r.status = 'ACTIVE'</code> on a <code>LEFT JOIN</code> silently turns it into an <code>INNER JOIN</code>! Put right-table filters inside the <code>ON</code> clause.",
          "• <code>NOT IN (subquery)</code> returns <strong>0 rows</strong> if the subquery has even one <code>NULL</code>—always use <code>NOT EXISTS</code>."
        ],
        codeLang: "SQL",
        code: `-- Safe divide-by-zero + NULL replacement
SELECT
    territory_id,
    ROUND(100.0 * completed_calls / NULLIF(planned_calls, 0), 2) AS completion_pct,
    COALESCE(region_name, 'UNASSIGNED') AS region_name
FROM dim_territory;

-- Find doctors with NO visits (Safe: NOT EXISTS instead of NOT IN)
SELECT d.doctor_id
FROM dim_doctor d
WHERE NOT EXISTS (
    SELECT 1 FROM fact_calls c WHERE c.doctor_id = d.doctor_id
);`,
        trap: "Interviewer Trap: 'If table A has 3 NULLs and table B has 2 NULLs, how many rows do INNER JOIN vs LEFT JOIN return?' Answer: NULLs NEVER match in INNER JOIN (0 rows); LEFT JOIN keeps all 3 left rows unmatched (3 rows)."
      },
      {
        id: "2.2",
        round: "r1",
        tags: [],
        mins: "15 min",
        title: "2.2 SQL Execution Order, WHERE vs HAVING, UNION vs UNION ALL & CTEs",
        spoken: "SQL executes in order: FROM -> JOIN -> WHERE -> GROUP BY -> HAVING -> SELECT -> DISTINCT -> ORDER BY -> LIMIT. Because WHERE runs before GROUP BY, it filters raw rows fast, whereas HAVING filters aggregated groups. I prefer UNION ALL over UNION when deduplication isn't needed because it skips an expensive sort, and CTEs over nested subqueries for readability.",
        intuition: [
          "<strong>Why Execution Order matters:</strong> You cannot use a column alias created in <code>SELECT</code> inside <code>WHERE</code> because <code>WHERE</code> runs <em>before</em> <code>SELECT</code>!",
          "<strong>DELETE vs TRUNCATE vs DROP:</strong> <code>DELETE</code> is logged row-by-row DML (can use WHERE & rollback); <code>TRUNCATE</code> deallocates data pages fast (keeps schema); <code>DROP</code> deletes data + table definition.",
          "<strong>CTE vs Temp Table (crucial for your 70% tuning story!):</strong> CTE exists only for one query; Temp/Staging tables physically materialize intermediate data so you don't re-run heavy logic across multiple stored-procedure steps."
        ],
        codeLang: "SQL",
        code: `-- Memory Aid: F-J-W-G-H-S-D-O-L
-- FROM -> JOIN -> WHERE -> GROUP BY -> HAVING -> SELECT -> DISTINCT -> ORDER BY -> LIMIT

WITH territory_sales AS (
    SELECT territory_id, SUM(call_count) AS total_calls
    FROM fact_calls
    WHERE call_date >= '2026-01-01'   -- fast row filter BEFORE grouping
    GROUP BY territory_id
    HAVING SUM(call_count) > 50       -- group filter AFTER aggregation
)
SELECT * FROM territory_sales ORDER BY total_calls DESC;`,
        trap: "Interviewer Trap: 'Can you filter a Window Function directly in WHERE?' No—Window Functions run in the SELECT phase (after WHERE/GROUP BY), so wrap the window function inside a CTE and filter in the outer WHERE."
      },
      {
        id: "2.3",
        round: "r2",
        tags: [],
        mins: "20 min",
        title: "2.3 SQL Coding: Self-Join Manager Salary & Nth Highest / Top-N Per Group",
        spoken: "For manager comparisons, I self-join the employee table on e.manager_id = m.emp_id. For Nth highest salary or Top-N per department, I always use DENSE_RANK() inside a CTE instead of LIMIT/OFFSET because DENSE_RANK handles salary ties cleanly without skipping ranks.",
        intuition: [
          "<strong>Rank Mnemonic ('Strict, Sports, Dense'):</strong>",
          "• <code>ROW_NUMBER()</code>: 1, 2, 3, 4 (never ties — best for <strong>deduplication</strong>)",
          "• <code>RANK()</code>: 1, 2, 2, 4 (skips rank 3 on a tie)",
          "• <code>DENSE_RANK()</code>: 1, 2, 2, 3 (no skipped ranks — best for <strong>Nth highest salary</strong>)"
        ],
        codeLang: "SQL",
        code: `-- 1. Employees earning more than their manager
SELECT e.emp_id, e.emp_name, e.salary AS emp_sal, m.salary AS mgr_sal
FROM employees e
JOIN employees m ON e.manager_id = m.emp_id
WHERE e.salary > m.salary;

-- 2. Top 2 highest salaries per department (handles ties safely)
WITH ranked AS (
    SELECT emp_id, dept_id, salary,
           DENSE_RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS rnk
    FROM employees
)
SELECT emp_id, dept_id, salary
FROM ranked
WHERE rnk <= 2;`,
        trap: "Interviewer Trap: What happens if you use LIMIT 1 OFFSET 2 for 3rd highest salary when two people tie for 1st? LIMIT/OFFSET returns the wrong salary! DENSE_RANK() gets it right every time."
      },
      {
        id: "2.4",
        round: "r2",
        tags: [],
        mins: "20 min",
        title: "2.4 SQL Coding: Find Duplicates & Safely Deduplicate Production Tables",
        spoken: "First I detect duplicates with GROUP BY HAVING COUNT(*) > 1. In production, I avoid running huge blind DELETEs directly on 100GB tables—I use ROW_NUMBER() partitioned by the business key ordered by updated_at DESC plus a deterministic tie-breaker, load rn = 1 into a clean staging table, archive duplicates, and swap cleanly.",
        intuition: [
          "<strong>Always include a tie-breaker in <code>ORDER BY</code></strong> (e.g., <code>ORDER BY updated_at DESC, event_id DESC</code>). Without a tie-breaker, two identical timestamps can pick random rows on re-runs (breaking idempotency!)."
        ],
        codeLang: "SQL",
        code: `-- Step 1: Detect duplicate keys
SELECT doctor_id, COUNT(*) AS cnt
FROM raw_doctors
GROUP BY doctor_id
HAVING COUNT(*) > 1;

-- Step 2: Keep strictly 1 latest deterministic record
WITH dedup AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY doctor_id
               ORDER BY updated_at DESC, record_id DESC
           ) AS rn
    FROM raw_doctors
)
SELECT * FROM dedup WHERE rn = 1;`,
        trap: "Interviewer Trap: For PostgreSQL in-place delete on small tables, mention 'DELETE FROM tbl WHERE ctid IN (...)' instead of looping row-by-row."
      },
      {
        id: "2.5",
        round: "r2",
        tags: [],
        mins: "20 min",
        title: "2.5 SQL Coding: MoM Growth (LAG), Running Total & Pivot (Conditional Aggregation)",
        spoken: "To compute Month-over-Month growth and running totals in one query, I aggregate monthly totals in a CTE, use LAG() for the previous month with NULLIF to prevent divide-by-zero, and use SUM() OVER with ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW. For row-to-column pivots, I use SUM(CASE WHEN...) inside one GROUP BY.",
        intuition: [
          "<strong>Why <code>ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW</code> matters:</strong> If two rows share the same ORDER BY value, default <code>RANGE</code> lumps ties together, whereas explicit <code>ROWS</code> keeps the running total strictly row-by-row."
        ],
        codeLang: "SQL",
        code: `-- MoM Growth + Running Total
WITH monthly AS (
    SELECT territory_id, DATE_TRUNC('month', call_date) AS mth, SUM(calls) AS tot
    FROM fact_calls GROUP BY 1, 2
)
SELECT territory_id, mth, tot,
       LAG(tot) OVER (PARTITION BY territory_id ORDER BY mth) AS prev_tot,
       ROUND(100.0 * (tot - LAG(tot) OVER (PARTITION BY territory_id ORDER BY mth))
             / NULLIF(LAG(tot) OVER (PARTITION BY territory_id ORDER BY mth), 0), 2) AS mom_pct,
       SUM(tot) OVER (PARTITION BY territory_id ORDER BY mth
                      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_tot
FROM monthly;

-- Conditional Aggregation Pivot (Single Table Scan!)
SELECT territory_id,
       SUM(CASE WHEN channel = 'IN_PERSON' THEN calls ELSE 0 END) AS in_person_calls,
       SUM(CASE WHEN channel = 'EMAIL'     THEN calls ELSE 0 END) AS email_calls
FROM fact_calls GROUP BY territory_id;`,
        trap: "Interviewer Trap: Explain why conditional aggregation (SUM(CASE WHEN...)) beats 3 self-joins: it reads the table only once instead of 3 times!"
      }
    ]
  },
  {
    id: "m3",
    week: "Week 3 · Module 3",
    title: "Data Modeling, Redshift & Your 70% Tuning Story",
    goal: "Own your v6 Redshift Medallion architecture (Staging -> Conformed -> Reporting), Snowflake Schema, SCD Type 1 & 2, and your flagship 70% SQL optimization win.",
    tasks: [
      {
        id: "3.1",
        round: "r1",
        tags: ["v6"],
        mins: "20 min",
        title: "3.1 Medallion in Redshift (Staging -> Conformed -> Reporting) & Snowflake Schema",
        spoken: "Inside Amazon Redshift, we organized data into three Medallion-style layers: Staging for raw COPY landing and deduplication, Conformed for standardized enterprise entities and SCD Type 1 and 2 history, and Reporting built in a Snowflake Schema powering Tableau KPI dashboards with normalized territory and product hierarchies.",
        intuition: [
          "<strong>CRITICAL alignment with your <code>v6</code> resume:</strong> Your old PDF said 'I prefer Star Schema', which clashes with <code>v6</code>! In <code>v6</code>, Project 1 explicitly uses <strong>Snowflake Schema</strong> in Redshift.",
          "<strong>Star vs Snowflake Schema:</strong> Star keeps flat, denormalized Dimension tables (fewer joins, fastest reads). Snowflake normalizes Dimensions into hierarchy sub-tables (e.g., <code>dim_territory -> dim_district -> dim_region</code>)—reducing redundant hierarchy updates and enforcing clean master-data governance in Pharma!",
          "<strong>Why 3 Redshift layers:</strong> Isolates Tableau users from half-loaded raw tables and makes SQL debugging modular."
        ],
        codeLang: "Architecture",
        code: `S3 Refined (Parquet)
   │  [Lambda runs Redshift COPY]
   ▼
1. STAGING Layer      -> Landing tables, NULL handling, dedup, truncate-reload per batch
   │  [PL/pgSQL Stored Procedures]
   ▼
2. CONFORMED Layer    -> Cleaned enterprise entities + SCD Type 1 & Type 2 history
   │  [Snowflake Schema Joins & Pre-Aggregations]
   ▼
3. REPORTING Layer    -> Normalized dim hierarchies + Fact KPIs -> Tableau Dashboards`,
        trap: "Interviewer Trap: 'Why Snowflake Schema in Redshift if Star Schema has fewer joins?' Answer: Our pharma territory hierarchies changed frequently and needed strict master-data normalization without duplicating attributes; Redshift DISTKEY ALL on small normalized dims kept join cost minimal."
      },
      {
        id: "3.2",
        round: "r2",
        tags: ["v6"],
        mins: "20 min",
        title: "3.2 SCD Type 1 & Type 2 in PostgreSQL / Redshift Stored Procedures",
        spoken: "SCD Type 1 overwrites changed attributes like a typo fix with no history, while SCD Type 2 preserves full historical changes using effective_start_date, effective_end_date, is_current, and a row_hash—wrapped inside a BEGIN...COMMIT transaction so reporting users never see partial state.",
        intuition: [
          "<strong>Pharma Use Case:</strong> If Doctor X moves from Territory North to Territory South today, last quarter's prescriptions must still stay credited to Territory North—only <strong>SCD Type 2</strong> preserves that historical truth!",
          "<strong>2-Step Transaction Pattern:</strong> Step 1 = Expire old active row (<code>UPDATE ... SET is_current=FALSE, end_date=CURRENT_DATE-1</code> where <code>row_hash</code> changed); Step 2 = <code>INSERT</code> brand new keys AND new version of changed rows with <code>is_current=TRUE, end_date='9999-12-31'</code>."
        ],
        codeLang: "SQL (PL/pgSQL)",
        code: `BEGIN;

-- 1. Expire existing active rows where tracked attributes changed
UPDATE conformed.dim_doctor t
SET is_current = FALSE,
    effective_end_date = CURRENT_DATE - 1
FROM staging.stg_doctor s
WHERE t.doctor_id = s.doctor_id
  AND t.is_current = TRUE
  AND t.row_hash <> s.row_hash;

-- 2. Insert brand new doctors AND new versions of changed doctors
INSERT INTO conformed.dim_doctor (doctor_id, territory_id, row_hash, effective_start_date, effective_end_date, is_current)
SELECT s.doctor_id, s.territory_id, s.row_hash, CURRENT_DATE, DATE '9999-12-31', TRUE
FROM staging.stg_doctor s
LEFT JOIN conformed.dim_doctor t
  ON s.doctor_id = t.doctor_id AND t.is_current = TRUE
WHERE t.doctor_id IS NULL;

COMMIT;`,
        trap: "Interviewer Trap: 'Why wrap Step 1 and Step 2 in BEGIN...COMMIT?' Answer: Atomicity—if the INSERT fails after UPDATE, Tableau never sees doctors with zero active rows."
      },
      {
        id: "3.3",
        round: "r1",
        tags: [],
        mins: "15 min",
        title: "3.3 Postgres B-Tree Indexes vs Redshift Distribution Styles & Sort Keys",
        spoken: "PostgreSQL is row-oriented and uses B-Tree indexes for fast OLTP lookups, trading off slightly slower writes. Amazon Redshift is a columnar MPP warehouse without traditional B-Tree indexes—instead it uses Distribution Styles (KEY, ALL, EVEN) to co-locate joins and Sort Keys so Zone Maps skip 1MB blocks.",
        intuition: [
          "<strong>Redshift DISTSTYLE Cheat Sheet:</strong>",
          "• <code>KEY</code>: Rows with same join key land on same compute slice (use on big Fact + big Dim sharing e.g. <code>doctor_id</code>).",
          "• <code>ALL</code>: Copies entire small Dim table (<5M rows) to every node -> <strong>zero network shuffle</strong> on joins!",
          "• <code>EVEN</code>: Round-robin spread when there's no dominant join key or high skew.",
          "<strong>Sort Keys:</strong> Put the most frequent date/WHERE filter column first (e.g., <code>call_date</code>) so Zone Maps skip irrelevant 1MB data blocks."
        ],
        codeLang: "Redshift DDL",
        code: `CREATE TABLE reporting.fact_calls (
    call_id      BIGINT,
    doctor_id    VARCHAR(32) DISTKEY,   -- co-locates joins on doctor_id
    territory_id VARCHAR(16),
    call_date    DATE
)
SORTKEY (call_date, territory_id);      -- Zone Maps skip non-matching date blocks`,
        trap: "Interviewer Trap: 'What happens if you join two huge tables distributed on DIFFERENT keys?' Answer: Redshift broadcasts/redistributes rows across compute nodes over the network—destroying query latency."
      },
      {
        id: "3.4",
        round: "r2",
        tags: ["v6"],
        mins: "20 min",
        title: "3.4 Memorize Flagship Story: Cutting SQL / PL-SQL Query Runtime by 70%",
        spoken: "On our 100GB+ pharma warehouse across 20+ tables, PL/SQL stored procedures were taking too long and risking Tableau SLA delays. I inspected execution plans using EXPLAIN and fixed four bottlenecks: eliminated row-by-row loops with set-based staged temp tables, rewrote non-sargable date functions and aligned Redshift DISTKEY/SORTKEY, moved from full table reloads to incremental date-window merges, and scheduled ANALYZE/VACUUM—cutting query runtime by 70%.",
        intuition: [
          "<strong>The 4-Point Story Formula (Speak in 60 seconds):</strong>",
          "1. <strong>Diagnose:</strong> Ran <code>EXPLAIN</code> / <code>EXPLAIN ANALYZE</code> to spot full scans, redistribution, and nested loops.",
          "2. <strong>Set-Based + Staging:</strong> Replaced repetitive subqueries & row loops with clean set-based staging tables.",
          "3. <strong>Sargable + Keys:</strong> Removed functions on filtered columns (e.g. <code>DATE(ts) = ...</code> -> range predicate <code>ts >= ... AND ts < ...</code>) and aligned Redshift <code>DISTKEY</code>/<code>SORTKEY</code>.",
          "4. <strong>Incremental + Stats:</strong> Switched full truncates to incremental loads and ran <code>VACUUM</code>/<code>ANALYZE</code> so query planner stats stayed accurate."
        ],
        codeLang: "SQL Pattern",
        code: `-- BAD (Non-sargable: breaks Sort Key / Index pruning!)
SELECT * FROM fact_calls WHERE EXTRACT(YEAR FROM call_date) = 2026;

-- GOOD (Sargable range: skips 90% of blocks via Zone Maps / Index!)
SELECT call_id, doctor_id, call_count
FROM fact_calls
WHERE call_date >= '2026-01-01' AND call_date < '2027-01-01';`,
        trap: "Interviewer Trap: 'What does VACUUM and ANALYZE do in Redshift/Postgres?' VACUUM reclaims space from deleted/updated rows and re-sorts unsorted regions; ANALYZE updates table statistics so the query optimizer picks the best join plan."
      },
      {
        id: "3.5",
        round: "r2",
        tags: ["v6"],
        mins: "15 min",
        title: "3.5 SQL PR Code Review Checklist (Supports 'Mentored Junior Engineers' Bullet!)",
        spoken: "When reviewing junior engineers' SQL PRs in GitHub, I check for six classic issues: missing non-aggregated columns in GROUP BY, filtering Window Functions in WHERE instead of a CTE, placing right-table filters in WHERE on a LEFT JOIN, missing table aliases on ambiguous columns, = NULL or NOT IN traps, and missing SELECT * column pruning.",
        intuition: [
          "<strong>Connects 2 `v6` bullets at once:</strong> Proves both your <strong>SQL mastery</strong> and your <strong>mentoring/code review leadership</strong> for Accenture's 'coach junior team members' requirement."
        ],
        codeLang: "Review Checklist",
        code: `1. Using SELECT * instead of explicit columns -> wastes I/O & network
2. Function wrapped on indexed/sort-key WHERE column -> breaks pruning
3. LEFT JOIN right-table filter in WHERE -> silently becomes INNER JOIN
4. NOT IN (subquery) without IS NOT NULL -> returns 0 rows on NULLs
5. Window function inside WHERE -> syntax error (needs CTE wrapper)
6. Missing tie-breaker in ROW_NUMBER() -> non-deterministic re-runs`,
        trap: "Interviewer Trap: 'Tell me about a real bug you caught in a junior's SQL PR.' Pick #1 + #3: 'A junior used SELECT * and put a right-table filter in WHERE on a LEFT JOIN—we fixed both together by showing the EXPLAIN plan drop 3x.'"
      }
    ]
  }
];
