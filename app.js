(function () {
  "use strict";

  const START_DATE = "2026-12-24"; // Day 1
  const TASKS_PER_DAY = 4; // 98 Q&As / 4 per day = 25 study days (Dec 24 -> Jan 17)
  const STORAGE_KEY = "lakhbeer_de_hub_v6";
  const PREV_SETTINGS_KEYS = ["lakhbeer_de_hub_v5", "lakhbeer_de_hub_v4", "lakhbeer_de_hub_v3", "lakhbeer_de_hub_v2"];
  const VIEW_ORDER = ["today", "roadmap", "calendar", "stories", "mock"];
  const TIER_WEIGHT = { p1: 1, p2: 2, p3: 3 };

  const MODULES = [
    ...(window.PREP_MODULES_PART1 || []),
    ...(window.PREP_MODULES_PART2 || [])
  ];
  const STORIES = window.V6_STORIES || [];
  const V6_SPECS = window.V6_QUICK_SPECS || [];

  const ALL_TASKS = [];
  const TASK_MAP = new Map();
  MODULES.forEach((mod, modIdx) => {
    mod.tasks = (mod.tasks || []).map((task, idx) => {
      const enriched = {
        ...task,
        tier: task.tier || "p2",
        moduleId: mod.id,
        moduleOrder: modIdx,
        taskOrder: idx,
        moduleWeek: mod.week || "",
        moduleTitle: mod.title,
        moduleGoal: mod.goal || ""
      };
      ALL_TASKS.push(enriched);
      TASK_MAP.set(enriched.id, enriched);
      return enriched;
    });
  });

  // Priority-sorted array: p1 Must-Know first -> p2 Core -> p3 Bonus (keeping topic grouping inside each tier!)
  const PRIORITY_TASKS = [...ALL_TASKS].sort((a, b) => {
    const tw = (TIER_WEIGHT[a.tier] || 2) - (TIER_WEIGHT[b.tier] || 2);
    if (tw !== 0) return tw;
    if (a.moduleOrder !== b.moduleOrder) return a.moduleOrder - b.moduleOrder;
    return a.taskOrder - b.taskOrder;
  });

  // ---------------------------------------------------------
  // Date helpers
  // ---------------------------------------------------------
  function pad2(n) {
    return String(n).padStart(2, "0");
  }

  function todayLocalStr() {
    const d = new Date();
    return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())}`;
  }

  function addDaysStr(dateStr, delta) {
    const [y, m, d] = dateStr.split("-").map(Number);
    const dt = new Date(Date.UTC(y, m - 1, d + delta));
    return `${dt.getUTCFullYear()}-${pad2(dt.getUTCMonth() + 1)}-${pad2(dt.getUTCDate())}`;
  }

  const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  const DAYS_SHORT = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];

  function formatShortDate(dateStr) {
    const [y, m, d] = dateStr.split("-").map(Number);
    const dt = new Date(Date.UTC(y, m - 1, d));
    return `${MONTHS[dt.getUTCMonth()]} ${d}`;
  }

  function formatFullDate(dateStr) {
    const [y, m, d] = dateStr.split("-").map(Number);
    const dt = new Date(Date.UTC(y, m - 1, d));
    return `${DAYS_SHORT[dt.getUTCDay()]}, ${MONTHS[dt.getUTCMonth()]} ${d}, ${y}`;
  }

  function escapeHtml(str) {
    if (str === null || str === undefined) return "";
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function formatMins(mins) {
    const s = String(mins || "4 min").trim();
    return /min/i.test(s) ? s : `${s} min`;
  }

  function copyText(text, btnEl) {
    if (!text) return;
    const prev = btnEl ? btnEl.textContent : "";
    const done = () => {
      if (!btnEl) return;
      btnEl.textContent = btnEl.classList.contains("rail-btn") ? "✓" : "Copied!";
      setTimeout(() => {
        btnEl.textContent = prev;
      }, 1200);
    };
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(done).catch(() => fallbackCopy(text, done));
    } else {
      fallbackCopy(text, done);
    }
  }

  function fallbackCopy(text, cb) {
    try {
      const ta = document.createElement("textarea");
      ta.value = text;
      ta.style.position = "fixed";
      ta.style.left = "-9999px";
      document.body.appendChild(ta);
      ta.select();
      document.execCommand("copy");
      document.body.removeChild(ta);
      if (cb) cb();
    } catch (_) {
      // Ignore fallback errors
    }
  }

  // ---------------------------------------------------------
  // Shared SVG Architecture / Concept Diagram Generator
  // ---------------------------------------------------------
  let svgSeq = 0;

  function svgBox(x, y, w, h, title, sub, fillVar, strokeVar) {
    return `<g>
      <rect x="${x}" y="${y}" width="${w}" height="${h}" rx="8" fill="${fillVar}" stroke="${strokeVar}" stroke-width="1.5" />
      <text x="${x + w / 2}" y="${y + (sub ? 18 : h / 2 + 4)}" font-size="11.5" font-weight="700" text-anchor="middle" fill="var(--text)">${escapeHtml(title)}</text>
      ${sub ? `<text x="${x + w / 2}" y="${y + 33}" font-size="9.5" text-anchor="middle" fill="var(--text-soft)">${escapeHtml(sub)}</text>` : ""}
    </g>`;
  }

  function svgArrow(x1, y1, x2, y2, label, markerId) {
    const mx = (x1 + x2) / 2;
    const my = (y1 + y2) / 2;
    return `<g>
      <line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" stroke="var(--text-dim)" stroke-width="1.6" marker-end="url(#${markerId})" />
      ${label ? `<text x="${mx}" y="${my - 5}" font-size="9" font-weight="700" text-anchor="middle" fill="var(--text-dim)">${escapeHtml(label)}</text>` : ""}
    </g>`;
  }

  function wrapSvg(caption, viewW, viewH, buildFn) {
    const mid = `ah_${++svgSeq}`;
    return `<div class="diagram-box">
      <div class="lesson-label">🗺️ Visual Architecture Diagram — ${escapeHtml(caption)}</div>
      <svg viewBox="0 0 ${viewW} ${viewH}" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="${escapeHtml(caption)}">
        <defs>
          <marker id="${mid}" markerWidth="8" markerHeight="6" refX="7" refY="3" orient="auto">
            <polygon points="0 0, 8 3, 0 6" fill="var(--text-dim)" />
          </marker>
        </defs>
        ${buildFn(mid)}
      </svg>
    </div>`;
  }

  function renderDiagramHtml(key) {
    if (!key) return "";
    if (key === "spark_arch") {
      return wrapSvg("Spark Query Execution & Catalyst Plan Flow", 620, 128, (m) =>
        svgBox(8, 14, 110, 44, "Driver Code", "Unresolved Plan", "var(--accent-soft)", "var(--accent)") +
        svgArrow(118, 36, 142, 36, "", m) +
        svgBox(144, 14, 114, 44, "Catalog Check", "Resolved Plan", "var(--surface-2)", "var(--border)") +
        svgArrow(258, 36, 282, 36, "", m) +
        svgBox(284, 14, 134, 44, "Catalyst Optimizer", "Pushdown + Physical", "var(--emerald-soft)", "var(--emerald)") +
        svgArrow(418, 36, 442, 36, "", m) +
        svgBox(444, 14, 166, 44, "DAG & Executors", "Stages -> Tasks in RAM", "var(--amber-soft)", "var(--amber)") +
        svgBox(144, 78, 466, 36, "Worker Nodes (Executors run parallel partition Tasks; Driver collects metadata)", "", "var(--surface-2)", "var(--border)")
      );
    }
    if (key === "jobs_stages_tasks") {
      return wrapSvg("1 Action = 1 Job | 2 Wide Ops = 3 Stages | 2 GB / 128 MB = 16 Tasks/Stage", 620, 115, (m) =>
        svgBox(8, 28, 86, 44, "1 Action", "1 Job Starts", "var(--accent-soft)", "var(--accent)") +
        svgArrow(94, 50, 122, 50, "", m) +
        svgBox(124, 24, 128, 52, "Stage 1", "Read + Narrow (16 tasks)", "var(--emerald-soft)", "var(--emerald)") +
        svgArrow(252, 50, 294, 50, "Wide 1", m) +
        svgBox(296, 24, 128, 52, "Stage 2", "After Shuffle 1 (16 tasks)", "var(--amber-soft)", "var(--amber)") +
        svgArrow(424, 50, 466, 50, "Wide 2", m) +
        svgBox(468, 24, 140, 52, "Stage 3", "Final Shuffle (16 tasks)", "var(--rose-soft)", "var(--rose)")
      );
    }
    if (key === "broadcast_vs_smj") {
      return wrapSvg("Broadcast Join (Zero Big Shuffle) vs Sort-Merge Join", 620, 132, () =>
        svgBox(10, 10, 290, 52, "Broadcast Hash Join (<10-100 MB Dim)", "Small Dim copied to ALL Executors -> 0 Big Shuffle", "var(--emerald-soft)", "var(--emerald)") +
        svgBox(10, 72, 290, 48, "Executor 1: Big[P1]+Dim  |  Executor 2: Big[P2]+Dim", "Fast in-RAM local join", "var(--surface-2)", "var(--border)") +
        svgBox(320, 10, 290, 52, "Sort-Merge Join (Both Large Tables)", "Shuffles & sorts matching keys across network", "var(--rose-soft)", "var(--rose)") +
        svgBox(320, 72, 290, 48, "Network Exchange (Shuffle) -> Sort -> Merge Join", "Necessary when Dim won't fit RAM", "var(--surface-2)", "var(--border)")
      );
    }
    if (key === "part_vs_bucket") {
      return wrapSvg("S3 Physical Partition Folders vs Hash Bucketing Files", 620, 118, () =>
        svgBox(10, 14, 286, 92, "Partitioning (Low Cardinality)", "s3://bucket/year=2026/month=12/part.parquet", "var(--accent-soft)", "var(--accent)") +
        svgBox(322, 14, 288, 92, "Bucketing (High Cardinality Join Keys)", "hash(doctor_id) % 32 -> 32 fixed bucket files", "var(--emerald-soft)", "var(--emerald)")
      );
    }
    if (key === "oom_diagram") {
      return wrapSvg("Driver OOM vs Executor OOM Triggers", 620, 115, () =>
        svgBox(10, 16, 288, 84, "Driver OOM (Coordinator Crash)", "collect() / toPandas() / Giant Broadcast table", "var(--rose-soft)", "var(--rose)") +
        svgBox(322, 16, 288, 84, "Executor OOM (Worker Task Crash)", "Skewed key / explode() / Excess RAM cache", "var(--amber-soft)", "var(--amber)")
      );
    }
    if (key === "redshift_medallion") {
      return wrapSvg("Amazon Redshift 3-Tier Medallion & Snowflake Reporting Flow", 620, 106, (m) =>
        svgBox(10, 24, 134, 48, "1. Staging Layer", "Lambda COPY from S3", "var(--surface-2)", "var(--border)") +
        svgArrow(144, 48, 174, 48, "SP", m) +
        svgBox(176, 24, 152, 48, "2. Conformed Layer", "Dedup + SCD Type 1/2", "var(--accent-soft)", "var(--accent)") +
        svgArrow(328, 48, 358, 48, "SP", m) +
        svgBox(360, 24, 150, 48, "3. Reporting Layer", "Snowflake Schema Views", "var(--emerald-soft)", "var(--emerald)") +
        svgArrow(510, 48, 536, 48, "", m) +
        svgBox(538, 24, 74, 48, "Tableau", "Fast BI", "var(--amber-soft)", "var(--amber)")
      );
    }
    if (key === "scd2_timeline") {
      return wrapSvg("SCD Type 2 Row Versioning (Doctor Moves North -> South)", 620, 112, (m) =>
        svgBox(10, 16, 278, 44, "v1 (Expired): sk=101 | doctor=D1 | North", "end_date=2026-12-23 | is_current = FALSE", "var(--rose-soft)", "var(--rose)") +
        svgArrow(288, 38, 326, 38, "Upsert", m) +
        svgBox(328, 16, 282, 44, "v2 (Active): sk=102 | doctor=D1 | South", "start=2026-12-24 | end=9999-12-31 | current=TRUE", "var(--emerald-soft)", "var(--emerald)") +
        svgBox(10, 70, 600, 30, "Atomic BEGIN...COMMIT transaction prevents mid-refresh gaps during Tableau queries", "", "var(--surface-2)", "var(--border)")
      );
    }
    if (key === "aws_project1") {
      return wrapSvg("Project 1: Event-Driven AWS Lakehouse & Redshift Pipeline", 620, 128, (m) =>
        svgBox(8, 14, 112, 44, "Multi-Src Raw S3", "Event Email + Trig", "var(--surface-2)", "var(--border)") +
        svgArrow(120, 36, 144, 36, "", m) +
        svgBox(146, 14, 116, 44, "AWS Glue ETL", "Clean + Null Handle", "var(--accent-soft)", "var(--accent)") +
        svgArrow(262, 36, 286, 36, "", m) +
        svgBox(288, 14, 120, 44, "Refined S3", "Parquet + Athena QA", "var(--emerald-soft)", "var(--emerald)") +
        svgArrow(408, 36, 434, 36, "S3 Event", m) +
        svgBox(436, 14, 174, 44, "Lambda COPY -> Redshift", "Medallion + Snowflake -> Tableau", "var(--amber-soft)", "var(--amber)") +
        svgBox(8, 76, 602, 36, "CloudWatch Structured Logs + SNS Failure Alerts + IAM Least Privilege + Quarantine Prefix", "", "var(--surface-2)", "var(--border)")
      );
    }
    if (key === "aws_project2") {
      return wrapSvg("Project 2: Sales Rep Route Optimization (EventBridge + OSRM on ECS + Salesforce)", 620, 132, (m) =>
        svgBox(8, 12, 132, 44, "EventBridge", "Monthly + Daily Run", "var(--accent-soft)", "var(--accent)") +
        svgArrow(140, 34, 164, 34, "", m) +
        svgBox(166, 12, 140, 44, "Redshift + Veeva DT", "Lambda & SQL Extract", "var(--surface-2)", "var(--border)") +
        svgArrow(306, 34, 330, 34, "", m) +
        svgBox(332, 12, 134, 44, "Location -> OSRM ECS", "Lat/Long -> Road Matrix", "var(--emerald-soft)", "var(--emerald)") +
        svgArrow(466, 34, 490, 34, "", m) +
        svgBox(492, 12, 118, 44, "Greedy Model", "-> Salesforce TM", "var(--amber-soft)", "var(--amber)") +
        svgBox(8, 74, 602, 42, "OSRM containerized in Amazon ECS avoids AWS Location matrix throttling; Glue processes staging/refined files", "", "var(--surface-2)", "var(--border)")
      );
    }
    if (key === "kafka_arch") {
      return wrapSvg("Apache Kafka Topic, Partitions, Offsets & Consumer Group Isolation", 620, 118, (m) =>
        svgBox(8, 28, 126, 52, "Producer (Key Hash)", "Orders/Doctor Events", "var(--accent-soft)", "var(--accent)") +
        svgArrow(134, 54, 168, 54, "Write", m) +
        svgBox(170, 14, 240, 82, "Topic: rx_events (Broker Cluster)", "P0 [0,1,2] | P1 [0,1] | P2 [0,1,2]", "var(--emerald-soft)", "var(--emerald)") +
        svgArrow(410, 54, 444, 54, "1:1 Lock", m) +
        svgBox(446, 14, 164, 82, "Consumer Group A", "C1<-P0, C2<-P1, C3<-P2", "var(--amber-soft)", "var(--amber)")
      );
    }
    if (key === "unity_catalog") {
      return wrapSvg("Databricks Unity Catalog 3-Level Namespace + AWS S3 Storage Credentials", 620, 132, (m) =>
        svgBox(8, 14, 174, 54, "Unity Catalog", "Control Plane + RBAC", "var(--accent-soft)", "var(--accent)") +
        svgArrow(182, 41, 212, 41, "", m) +
        svgBox(214, 14, 194, 54, "Catalog.Schema.Table", "pharma_prod.gold.fact_calls", "var(--emerald-soft)", "var(--emerald)") +
        svgArrow(408, 41, 454, 41, "IAM Role", m) +
        svgBox(456, 14, 154, 54, "External Location", "s3://refined/delta/ (VPC)", "var(--amber-soft)", "var(--amber)") +
        svgBox(8, 82, 602, 36, "Data Plane VPC Clusters use UC Storage Credentials (Zero Hardcoded Keys)", "", "var(--surface-2)", "var(--border)")
      );
    }
    return "";
  }

  // ---------------------------------------------------------
  // Persistent State
  // ---------------------------------------------------------
  function loadState() {
    let parsed = null;
    try {
      const raw = localStorage.getItem(STORAGE_KEY);
      if (raw) parsed = JSON.parse(raw);
    } catch (_) {
      parsed = null;
    }

    let carryTheme = "light";
    let carryLeaves = [];
    if (!parsed) {
      for (const k of PREV_SETTINGS_KEYS) {
        try {
          const oldRaw = localStorage.getItem(k);
          if (oldRaw) {
            const oldObj = JSON.parse(oldRaw);
            if (oldObj && oldObj.theme) carryTheme = oldObj.theme;
            if (oldObj && Array.isArray(oldObj.leaveDays)) carryLeaves = oldObj.leaveDays;
            break;
          }
        } catch (_) {
          // ignore
        }
      }
    }

    return {
      completed: new Set(parsed && Array.isArray(parsed.completed) ? parsed.completed : []),
      leaveDays: new Set(parsed && Array.isArray(parsed.leaveDays) ? parsed.leaveDays : carryLeaves),
      theme: (parsed && parsed.theme) || carryTheme,
      view: (parsed && VIEW_ORDER.includes(parsed.view)) ? parsed.view : "today",
      selectedDate: (parsed && parsed.selectedDate) || null,
      todaySwipeOverride: parsed && typeof parsed.todaySwipeOverride === "boolean" ? parsed.todaySwipeOverride : null,
      todayFocus: null,
      classicFilter: "all",
      search: "",
      openTasks: new Set(),
      mockIdx: 0,
      mockFlipped: false,
      mockPool: []
    };
  }

  const state = loadState();

  function saveState() {
    try {
      localStorage.setItem(
        STORAGE_KEY,
        JSON.stringify({
          completed: Array.from(state.completed),
          leaveDays: Array.from(state.leaveDays),
          theme: state.theme,
          view: state.view,
          selectedDate: state.selectedDate,
          todaySwipeOverride: state.todaySwipeOverride
        })
      );
    } catch (_) {
      // Storage unavailable
    }
  }

  function isMobileViewport() {
    return window.innerWidth <= 768;
  }

  function isTodaySwipeActive() {
    if (state.todaySwipeOverride !== null) return state.todaySwipeOverride;
    return isMobileViewport();
  }

  // ---------------------------------------------------------
  // Priority Schedule Builder (Day 1 = 2026-12-24, 4 Q&As/day, Must-Know first!)
  // ---------------------------------------------------------
  function buildSchedule() {
    const todayStr = todayLocalStr();
    const days = [];
    const dayByDate = new Map();
    const taskToDay = new Map();

    let cursor = 0;
    let studyDayNum = 0;
    let offset = 0;
    const maxLoop = 120;

    while (cursor < PRIORITY_TASKS.length && offset < maxLoop) {
      const dateStr = addDaysStr(START_DATE, offset);
      const isLeave = state.leaveDays.has(dateStr);
      const isToday = dateStr === todayStr;
      const isPast = dateStr < todayStr;

      if (isLeave) {
        const entry = {
          dateStr,
          shortDate: formatShortDate(dateStr),
          fullDate: formatFullDate(dateStr),
          calendarDayNum: offset + 1,
          studyDayNum: null,
          isLeave: true,
          isToday,
          isPast,
          tasks: [],
          doneCount: 0,
          status: "yellow",
          statusLabel: "Leave (+1 Shift)"
        };
        days.push(entry);
        dayByDate.set(dateStr, entry);
      } else {
        studyDayNum += 1;
        const assigned = PRIORITY_TASKS.slice(cursor, cursor + TASKS_PER_DAY);
        cursor += assigned.length;

        const doneCount = assigned.filter((t) => state.completed.has(t.id)).length;
        let status = "upcoming";
        let statusLabel = "Upcoming";

        if (doneCount === assigned.length && assigned.length > 0) {
          status = "green";
          statusLabel = `Done (${doneCount}/${assigned.length})`;
        } else if (isPast) {
          if (doneCount === 0) {
            status = "red";
            statusLabel = `Missed (0/${assigned.length})`;
          } else {
            status = "yellow";
            statusLabel = `Partial (${doneCount}/${assigned.length})`;
          }
        } else if (isToday) {
          status = doneCount > 0 ? "yellow" : "today";
          statusLabel = doneCount > 0 ? `In Progress (${doneCount}/${assigned.length})` : "Today Target";
        } else if (doneCount > 0) {
          status = "yellow";
          statusLabel = `Ahead (${doneCount}/${assigned.length})`;
        }

        const entry = {
          dateStr,
          shortDate: formatShortDate(dateStr),
          fullDate: formatFullDate(dateStr),
          calendarDayNum: offset + 1,
          studyDayNum,
          isLeave: false,
          isToday,
          isPast,
          tasks: assigned,
          doneCount,
          status,
          statusLabel
        };

        days.push(entry);
        dayByDate.set(dateStr, entry);
        assigned.forEach((t) => taskToDay.set(t.id, entry));
      }

      offset += 1;
    }

    const missedDays = days.filter((d) => d.isPast && !d.isLeave && d.doneCount === 0);
    const incompletePastDays = days.filter((d) => d.isPast && !d.isLeave && d.doneCount < d.tasks.length);
    const overdueTasks = [];
    incompletePastDays.forEach((d) => {
      d.tasks.forEach((t) => {
        if (!state.completed.has(t.id)) overdueTasks.push(t);
      });
    });

    const greenDays = days.filter((d) => d.status === "green");
    const yellowDays = days.filter((d) => d.status === "yellow");
    const todayEntry = dayByDate.get(todayStr) || null;
    const dueTodayTasks = todayEntry ? todayEntry.tasks : [];

    return {
      todayStr,
      days,
      dayByDate,
      taskToDay,
      missedDays,
      incompletePastDays,
      overdueTasks,
      greenDays,
      yellowDays,
      todayEntry,
      dueTodayTasks
    };
  }

  // ---------------------------------------------------------
  // DOM References
  // ---------------------------------------------------------
  const $ = (sel) => document.querySelector(sel);
  const $$ = (sel) => Array.from(document.querySelectorAll(sel));

  const els = {
    delayAlertBtn: $("#delayAlertBtn"),
    delayAlertText: $("#delayAlertText"),
    doneCount: $("#doneCount"),
    totalCount: $("#totalCount"),
    overallFill: $("#overallFill"),
    overallPct: $("#overallPct"),
    todaySwipeToggleBtn: $("#todaySwipeToggleBtn"),
    themeToggle: $("#themeToggle"),
    exportBtn: $("#exportBtn"),
    importInput: $("#importInput"),
    exportBtnMobile: $("#exportBtnMobile"),
    importInputMobile: $("#importInputMobile"),
    streakMsg: $("#streakMsg"),

    topNavTabs: $("#topNavTabs"),
    igBottomNav: $("#igBottomNav"),
    mainViewport: $("#mainViewport"),

    // Today
    mobileDayPill: $("#mobileDayPill"),
    todayHeaderCard: $("#todayHeaderCard"),
    todayDateLabel: $("#todayDateLabel"),
    todayHeading: $("#todayHeading"),
    todaySubtext: $("#todaySubtext"),
    toggleTodayModeBtn: $("#toggleTodayModeBtn"),
    missedWarningBanner: $("#missedWarningBanner"),
    todayFocusBar: $("#todayFocusBar"),
    todayFocusLabel: $("#todayFocusLabel"),
    backToTodayBtn: $("#backToTodayBtn"),
    todaySwipeShell: $("#todaySwipeShell"),
    todaySwipeFeed: $("#todaySwipeFeed"),
    todayTasksHost: $("#todayTasksHost"),

    // Topic Bank
    resetProgressBtn: $("#resetProgressBtn"),
    moduleNavList: $("#moduleNavList"),
    searchInput: $("#searchInput"),
    filterPills: $("#filterPills"),
    expandAllBtn: $("#expandAllBtn"),
    collapseAllBtn: $("#collapseAllBtn"),
    modulesContainer: $("#modulesContainer"),

    // Calendar
    calStatsHost: $("#calStatsHost"),
    calendarGrid: $("#calendarGrid"),
    selectedDayPanel: $("#selectedDayPanel"),

    // Stories & Mock
    v6SpecsHost: $("#v6SpecsHost"),
    storiesContainer: $("#storiesContainer"),
    v6GrillCount: $("#v6GrillCount"),
    v6GrillHost: $("#v6GrillHost"),
    swipeV6GrillBtn: $("#swipeV6GrillBtn"),
    mockCategory: $("#mockCategory"),
    nextCardBtn: $("#nextCardBtn"),
    mockCardHost: $("#mockCardHost")
  };

  function getTierBadgeHtml(tier) {
    if (tier === "p1") return `<span class="badge b-p1">🔥 Must-Know</span>`;
    if (tier === "p3") return `<span class="badge b-p3">📌 Bonus</span>`;
    return `<span class="badge b-p2">⚡ Core</span>`;
  }

  function buildFullAnswerSectionsHtml(task) {
    const intuitionItems = (task.intuition || []).map((line) => `<li>${line}</li>`).join("");
    const diagramHtml = renderDiagramHtml(task.diagram);

    const codeSection = task.code
      ? `<div class="code-wrap">
          <div class="code-top">
            <span>${escapeHtml((task.codeLang || "code").toUpperCase())}</span>
            <button type="button" class="copy-btn" data-copy-task="${escapeHtml(task.id)}">Copy Code</button>
          </div>
          <pre><code class="language-${escapeHtml(task.codeLang || "text")}">${escapeHtml(task.code)}</code></pre>
        </div>`
      : "";

    const trapSection = task.trap
      ? `<div class="trap-box">
          <div class="lesson-label">⚠️ Counter Question Alert</div>
          <div>${escapeHtml(task.trap)}</div>
        </div>`
      : "";

    return `
      <div class="spoken-box">
        <div class="lesson-label">🎙️ Say This Exact Answer (Dictate to Interviewer)</div>
        <div>${escapeHtml(task.spoken)}</div>
      </div>
      ${diagramHtml}
      <div class="intuition-box">
        <div class="lesson-label">🔑 Key Memory Hooks (Quick Recall)</div>
        <ul>${intuitionItems}</ul>
      </div>
      ${codeSection}
      ${trapSection}
    `;
  }

  function buildTaskCardHtml(task, schedule, options = {}) {
    const isDone = state.completed.has(task.id);
    const isOpen = options.forceOpen || state.openTasks.has(task.id);
    const dayInfo = schedule.taskToDay.get(task.id);
    const isOverdue = Boolean(dayInfo && dayInfo.isPast && !state.completed.has(task.id));

    const tierBadge = getTierBadgeHtml(task.tier);
    const roundBadge = task.round === "r1"
      ? `<span class="badge b-r1">Round 1</span>`
      : `<span class="badge b-r2">Round 2</span>`;
    const v6Badge = (task.tags || []).includes("v6")
      ? `<span class="badge b-v6">Resume v6</span>`
      : "";
    const dayBadge = dayInfo && dayInfo.studyDayNum
      ? `<span class="badge ${isOverdue ? "b-due" : "b-day"}">${isOverdue ? "DUE · " : "Day " + dayInfo.studyDayNum + " · "}${escapeHtml(dayInfo.shortDate)}</span>`
      : "";
    const timeBadge = `<span class="badge b-time">${escapeHtml(formatMins(task.mins))}</span>`;

    return `<article class="task-card ${isDone ? "completed" : ""} ${isOpen ? "open" : ""}" data-task-id="${escapeHtml(task.id)}">
      <div class="task-head" data-toggle-task="${escapeHtml(task.id)}">
        <input type="checkbox" class="task-check" ${isDone ? "checked" : ""} data-check-task="${escapeHtml(task.id)}" aria-label="Mark completed" />
        <div class="task-head-main">
          <div class="task-badges">
            ${tierBadge}${roundBadge}${v6Badge}${dayBadge}${timeBadge}
          </div>
          <h3 class="task-title">${escapeHtml(task.title)}</h3>
        </div>
        <span class="toggle-arrow">${isOpen ? "Hide ▲" : "Study ▼"}</span>
      </div>
      <div class="task-body">
        ${buildFullAnswerSectionsHtml(task)}
        <div class="task-actions">
          <button type="button" class="btn sm" data-open-today-swipe="${escapeHtml(task.id)}">📱 Open in Swipe</button>
          <button type="button" class="btn sm primary" data-check-task="${escapeHtml(task.id)}">
            ${isDone ? "✓ Completed (Undo)" : "✓ Mark Task Done"}
          </button>
        </div>
      </div>
    </article>`;
  }

  // ---------------------------------------------------------
  // Renders
  // ---------------------------------------------------------
  function renderTopBarAndMeta(schedule) {
    const done = state.completed.size;
    const total = ALL_TASKS.length;
    const pct = total ? Math.round((done / total) * 100) : 0;

    if (els.doneCount) els.doneCount.textContent = String(done);
    if (els.totalCount) els.totalCount.textContent = String(total);
    if (els.overallFill) els.overallFill.style.width = `${pct}%`;
    if (els.overallPct) els.overallPct.textContent = `${pct}%`;

    if (els.delayAlertBtn && els.delayAlertText) {
      const incompleteCount = schedule.incompletePastDays.length;
      const overdueTasks = schedule.overdueTasks.length;
      els.delayAlertBtn.classList.toggle("behind", overdueTasks > 0);
      els.delayAlertText.textContent = overdueTasks > 0
        ? `⚠️ ${overdueTasks} Due (${incompleteCount}d)`
        : "0 Due";
    }

    if (els.mobileDayPill) {
      const te = schedule.todayEntry;
      if (te) {
        const doneT = te.tasks.filter((t) => state.completed.has(t.id)).length;
        els.mobileDayPill.textContent = `Day ${te.studyDayNum} · ${doneT}/${te.tasks.length}`;
      } else {
        els.mobileDayPill.textContent = `${done}/${total}`;
      }
    }

    if (els.streakMsg) {
      if (done === 0) {
        els.streakMsg.textContent = `Start Day 1 today (${TASKS_PER_DAY} Q&As/day, 🔥 Must-Know first!)`;
      } else if (done === total) {
        els.streakMsg.textContent = `100% Complete! All ${total} Q&As mastered.`;
      } else {
        els.streakMsg.textContent = `${done}/${total} Q&As done · ${schedule.greenDays.length} green day(s)`;
      }
    }

    // Toggle Swipe vs List inside Today view!
    const swipeOn = isTodaySwipeActive();
    if (els.todaySwipeToggleBtn) {
      els.todaySwipeToggleBtn.classList.toggle("primary", swipeOn);
      els.todaySwipeToggleBtn.innerHTML = swipeOn
        ? `📱<span class="hide-mobile"> Swipe: ON</span>`
        : `📋<span class="hide-mobile"> List Mode</span>`;
    }
    if (els.toggleTodayModeBtn) {
      els.toggleTodayModeBtn.textContent = swipeOn ? "📋 Switch to List View" : "📱 Switch to Swipe View";
    }
    if (els.todayHeaderCard) {
      els.todayHeaderCard.classList.toggle("swipe-compact", swipeOn);
    }
    if (els.todaySwipeShell && els.todayTasksHost) {
      els.todaySwipeShell.classList.toggle("hidden", !swipeOn);
      els.todayTasksHost.classList.toggle("hidden", swipeOn);

      if (swipeOn && isMobileViewport()) {
        const topH = document.querySelector(".topbar")?.getBoundingClientRect().height || 42;
        const focusH = els.todayFocusBar && !els.todayFocusBar.classList.contains("hidden")
          ? els.todayFocusBar.getBoundingClientRect().height + 8
          : 0;
        const navH = els.igBottomNav ? els.igBottomNav.getBoundingClientRect().height || 46 : 0;
        const avail = Math.max(360, Math.floor(window.innerHeight - topH - focusH - navH - 12));
        els.todaySwipeShell.style.height = `${avail}px`;
      } else if (swipeOn) {
        els.todaySwipeShell.style.height = "calc(100dvh - 235px)";
      } else {
        els.todaySwipeShell.style.height = "";
      }
    }
  }

  function taskMatchesFilter(task, filterKey, schedule) {
    const todayStr = schedule.todayStr;
    const dayInfo = schedule.taskToDay.get(task.id);

    if (filterKey && filterKey.startsWith("mod:")) {
      return task.moduleId === filterKey.slice(4);
    }
    if (filterKey === "p1" || filterKey === "p2" || filterKey === "p3") {
      return task.tier === filterKey;
    }
    if (filterKey === "pending") return !state.completed.has(task.id);
    if (filterKey === "today") {
      if (!dayInfo) return false;
      return dayInfo.dateStr === todayStr || (!state.completed.has(task.id) && dayInfo.dateStr <= todayStr);
    }
    if (filterKey === "v6") return (task.tags || []).includes("v6");
    if (filterKey === "r1") return task.round === "r1";
    if (filterKey === "r2") return task.round === "r2";
    return true;
  }

  function renderTodayView(schedule) {
    const todayStr = schedule.todayStr;
    const isBeforeStart = todayStr < START_DATE;
    const targetEntry = isBeforeStart ? schedule.dayByDate.get(START_DATE) : schedule.todayEntry;

    if (els.todayDateLabel) {
      if (isBeforeStart) {
        els.todayDateLabel.textContent = `Starts ${formatShortDate(START_DATE)} (Day 1)`;
      } else if (targetEntry) {
        els.todayDateLabel.textContent = `Day ${targetEntry.studyDayNum} · ${targetEntry.fullDate}`;
      } else {
        els.todayDateLabel.textContent = `${formatFullDate(todayStr)} · Schedule Complete`;
      }
    }

    // Missed warning banner (automatic due tracking)
    if (els.missedWarningBanner) {
      if (schedule.incompletePastDays.length > 0) {
        const missedLabels = schedule.incompletePastDays
          .slice(0, 4)
          .map((d) => `${d.shortDate} (${d.doneCount}/${d.tasks.length})`)
          .join(", ");
        const extra = schedule.incompletePastDays.length > 4 ? ` +${schedule.incompletePastDays.length - 4}` : "";
        els.missedWarningBanner.classList.remove("hidden");
        els.missedWarningBanner.innerHTML = `
          <div>
            <strong>⚠️ ${schedule.overdueTasks.length} Due Question(s) from ${schedule.incompletePastDays.length} missed day(s):</strong>
            ${escapeHtml(missedLabels + extra)} — included automatically in Today's Queue below.
          </div>
          <div style="display:flex;gap:6px;margin-top:6px;flex-wrap:wrap;">
            <button type="button" class="btn sm" id="gotoCalFromBannerBtn">View Consistency Calendar</button>
          </div>
        `;
        const calBtn = $("#gotoCalFromBannerBtn");
        if (calBtn) calBtn.addEventListener("click", () => switchView("calendar"));
      } else {
        els.missedWarningBanner.classList.add("hidden");
        els.missedWarningBanner.innerHTML = "";
      }
    }

    if (!targetEntry) {
      if (els.todayHeading) els.todayHeading.textContent = `All ${schedule.days.length} Scheduled Days Complete!`;
      if (els.todaySubtext) els.todaySubtext.textContent = "Any unfinished past due questions appear below, or browse Topic Q&A Bank.";
    } else {
      const doneToday = targetEntry.tasks.filter((t) => state.completed.has(t.id)).length;
      const dueMsg = schedule.overdueTasks.length > 0 ? ` + ${schedule.overdueTasks.length} Due` : "";
      if (els.todayHeading) {
        els.todayHeading.textContent = doneToday === targetEntry.tasks.length && !schedule.overdueTasks.length
          ? `Today Done (${doneToday}/${targetEntry.tasks.length} Green!)`
          : `Today's Target (${doneToday}/${targetEntry.tasks.length}${dueMsg})`;
      }
      if (els.todaySubtext) {
        els.todaySubtext.textContent = doneToday === targetEntry.tasks.length && !schedule.overdueTasks.length
          ? "Today is marked Green on your calendar! Open Topics to practice extra Q&As."
          : `Priority sorted: read all ${targetEntry.tasks.length} Today questions${schedule.overdueTasks.length ? " + overdue Due items" : ""} below.`;
      }
    }

    // Build Today Queue (No filters: Overdue unpaid questions + Today's questions!) OR optional Topic Focus when user tapped "Swipe Topic"
    const focus = state.todayFocus;
    if (els.todayFocusBar && els.todayFocusLabel) {
      els.todayFocusBar.classList.toggle("hidden", !focus);
      if (focus) els.todayFocusLabel.textContent = focus.label;
    }

    let swipePool = [];
    if (focus && Array.isArray(focus.taskIds)) {
      swipePool = focus.taskIds.map((id) => TASK_MAP.get(id)).filter(Boolean);
    } else {
      const seenIds = new Set();
      [...schedule.overdueTasks, ...(targetEntry ? targetEntry.tasks : PRIORITY_TASKS.filter((t) => !state.completed.has(t.id)).slice(0, 4))].forEach((t) => {
        if (t && !seenIds.has(t.id)) {
          seenIds.add(t.id);
          swipePool.push(t);
        }
      });
    }

    // 1. Render Unified Vertical Swipe Feed inside Today (#todaySwipeFeed)
    if (els.todaySwipeFeed) {
      if (!swipePool.length) {
        els.todaySwipeFeed.innerHTML = `<article class="reel-slide">
          <div style="margin:auto;text-align:center;padding:24px;">
            <h3>🎉 Nothing Pending Today!</h3>
            <p class="muted">You're 100% caught up! Tap <strong>Topics</strong> below to browse any question.</p>
          </div>
        </article>`;
      } else {
        els.todaySwipeFeed.innerHTML = swipePool.map((task, idx) => {
          const isDone = state.completed.has(task.id);
          const dayInfo = schedule.taskToDay.get(task.id);
          const isOverdue = Boolean(dayInfo && dayInfo.isPast && !isDone);
          const tierBadge = getTierBadgeHtml(task.tier);
          const roundBadge = task.round === "r1"
            ? `<span class="badge b-r1">R1</span>`
            : `<span class="badge b-r2">R2</span>`;
          const dayBadge = dayInfo && dayInfo.studyDayNum
            ? `<span class="badge ${isOverdue ? "b-due" : "b-day"}">${isOverdue ? "⚠️ DUE · " : "Day " + dayInfo.studyDayNum + " · "}${escapeHtml(dayInfo.shortDate)}</span>`
            : "";

          return `<article class="reel-slide ${isDone ? "completed" : ""}" data-task-id="${escapeHtml(task.id)}" data-slide-index="${idx}">
            <div class="reel-top-meta">
              <div class="task-badges">
                ${tierBadge}${roundBadge}${dayBadge}
              </div>
              <span class="reel-counter">${idx + 1} / ${swipePool.length}</span>
            </div>

            <h3 class="reel-title">${escapeHtml(task.title)}</h3>
            <div class="muted" style="font-size:0.74rem;margin:0 0 5px;">${escapeHtml(task.moduleTitle)}</div>

            <!-- ALL CONTENT STACKED VERTICALLY ON ONE SCROLLABLE PAGE -->
            <div class="reel-stage">
              ${buildFullAnswerSectionsHtml(task)}
            </div>

            <div class="reel-rail">
              <button type="button" class="rail-btn ${isDone ? "done" : ""}" data-check-task="${escapeHtml(task.id)}" aria-label="Mark done">${isDone ? "✓" : "○"}</button>
              <span class="rail-label">${isDone ? "Done" : "Mark"}</span>

              <button type="button" class="rail-btn" data-rail-copy="${escapeHtml(task.id)}" aria-label="Copy answer or code">📋</button>
              <span class="rail-label">Copy</span>

              <button type="button" class="rail-btn" data-reel-step="-1" data-from-idx="${idx}" aria-label="Previous question">▲</button>
              <span class="rail-label">Prev</span>

              <button type="button" class="rail-btn" data-reel-step="1" data-from-idx="${idx}" aria-label="Next question">▼</button>
              <span class="rail-label">Next</span>
            </div>

            <div class="reel-bottom-hint">
              <span>Scroll down for Diagram, Hooks, Code &amp; Counter Q</span>
              <span>▲▼ Next Q</span>
            </div>
          </article>`;
        }).join("");
      }
    }

    // 2. Render Classic List View for Today (#todayTasksHost)
    if (els.todayTasksHost) {
      if (!targetEntry) {
        const nextIncomplete = PRIORITY_TASKS.filter((t) => !state.completed.has(t.id)).slice(0, 4);
        els.todayTasksHost.innerHTML = nextIncomplete.length
          ? nextIncomplete.map((t, idx) => buildTaskCardHtml(t, schedule, { forceOpen: idx === 0 })).join("")
          : `<div class="module-block" style="padding:18px;text-align:center;">🎉 All ${ALL_TASKS.length} Q&amp;As done!</div>`;
      } else if (targetEntry.isLeave) {
        const nextDay = schedule.days.find((d) => d.dateStr > targetEntry.dateStr && !d.isLeave);
        els.todayTasksHost.innerHTML = `<div class="module-block" style="padding:16px;">🟡 Leave Day active. Next study target: <strong>${escapeHtml(nextDay ? nextDay.fullDate : "Complete")}</strong>.</div>`;
      } else {
        const todayCards = targetEntry.tasks
          .map((t, idx) => buildTaskCardHtml(t, schedule, { forceOpen: idx === 0 && !state.completed.has(t.id) }))
          .join("");
        const overdueBlock = schedule.overdueTasks.length > 0
          ? `<section class="module-block">
              <div class="module-header">
                <div>
                  <div class="module-kicker" style="color:var(--rose);">Delay Catch-up</div>
                  <h3 class="module-title">Pending From Previous Days</h3>
                </div>
                <span class="module-prog-text" style="color:var(--rose);">${schedule.overdueTasks.length} due</span>
              </div>
              <div class="task-list">${schedule.overdueTasks.map((t) => buildTaskCardHtml(t, schedule)).join("")}</div>
            </section>`
          : "";
        els.todayTasksHost.innerHTML = `
          <section class="module-block">
            <div class="module-header">
              <div>
                <div class="module-kicker">Day ${targetEntry.studyDayNum} Target · ${escapeHtml(targetEntry.shortDate)}</div>
                <h3 class="module-title">Today's ${targetEntry.tasks.length} Priority Questions</h3>
              </div>
              <span class="module-prog-text">${targetEntry.tasks.filter((t) => state.completed.has(t.id)).length}/${targetEntry.tasks.length} done</span>
            </div>
            <div class="task-list">${todayCards}</div>
          </section>
          ${overdueBlock}
        `;
      }
    }
  }

  function renderTopicBank(schedule) {
    if (els.moduleNavList) {
      els.moduleNavList.innerHTML = MODULES.map((mod) => {
        const total = (mod.tasks || []).length;
        const done = (mod.tasks || []).filter((t) => state.completed.has(t.id)).length;
        return `<li>
          <button type="button" class="module-nav-btn ${done === total && total > 0 ? "done" : ""}" data-jump-mod="${escapeHtml(mod.id)}">
            <span>
              <span class="mod-nav-title">${escapeHtml(mod.title)}</span>
              <span class="mod-nav-meta">${escapeHtml(mod.week || "")}</span>
            </span>
            <span class="mod-count">${done}/${total}</span>
          </button>
        </li>`;
      }).join("");
    }

    if (!els.modulesContainer) return;
    const q = state.search.trim().toLowerCase();
    const filterKey = state.classicFilter;

    const blocks = MODULES.map((mod) => {
      // Keep related topic sequence while sorting p1 Must-Know -> p2 Core -> p3 Bonus cleanly!
      const orderedModTasks = [...(mod.tasks || [])].sort((a, b) => (TIER_WEIGHT[a.tier] || 2) - (TIER_WEIGHT[b.tier] || 2));
      const filteredTasks = orderedModTasks.filter((task) => {
        if (!taskMatchesFilter(task, filterKey, schedule)) return false;
        if (!q) return true;
        const haystack = [task.title, task.spoken, task.code || "", task.trap || "", mod.title].join(" ").toLowerCase();
        return haystack.includes(q);
      });

      if (!filteredTasks.length) return "";

      const total = (mod.tasks || []).length;
      const done = (mod.tasks || []).filter((t) => state.completed.has(t.id)).length;
      const cardsHtml = filteredTasks.map((t) => buildTaskCardHtml(t, schedule)).join("");

      return `<section class="module-block" id="mod-${escapeHtml(mod.id)}">
        <div class="module-header">
          <div>
            <div class="module-kicker">${escapeHtml(mod.week || "")}</div>
            <h2 class="module-title">${escapeHtml(mod.title)}</h2>
            <p class="module-goal">${escapeHtml(mod.goal || "")}</p>
          </div>
          <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;">
            <span class="module-prog-text">${done}/${total} Done</span>
            <button type="button" class="btn sm primary" data-swipe-topic="${escapeHtml(mod.id)}">📱 Swipe Topic</button>
          </div>
        </div>
        <div class="task-list">${cardsHtml}</div>
      </section>`;
    }).filter(Boolean);

    els.modulesContainer.innerHTML = blocks.length
      ? blocks.join("")
      : `<div class="module-block" style="padding:18px;text-align:center;">No questions match your filter or search query.</div>`;
  }

  function renderCalendarView(schedule) {
    if (els.calStatsHost) {
      els.calStatsHost.innerHTML = `
        <div class="cal-stat green"><div class="num">${schedule.greenDays.length}</div><div class="lbl">Green Days</div></div>
        <div class="cal-stat red"><div class="num">${schedule.missedDays.length}</div><div class="lbl">Missed Days (Red)</div></div>
        <div class="cal-stat yellow"><div class="num">${schedule.yellowDays.length}</div><div class="lbl">Partial Days</div></div>
        <div class="cal-stat blue"><div class="num">${schedule.overdueTasks.length}</div><div class="lbl">Auto Due Qs</div></div>
      `;
    }

    if (!state.selectedDate || !schedule.dayByDate.has(state.selectedDate)) {
      state.selectedDate = schedule.todayEntry
        ? schedule.todayEntry.dateStr
        : (schedule.days[0] ? schedule.days[0].dateStr : START_DATE);
    }

    if (els.calendarGrid) {
      els.calendarGrid.innerHTML = schedule.days.map((day) => {
        const cls = ["cal-day"];
        if (day.status === "green") cls.push("st-green");
        else if (day.status === "yellow") cls.push("st-yellow");
        else if (day.status === "red") cls.push("st-red");
        if (day.isToday) cls.push("st-today");
        if (day.dateStr === state.selectedDate) cls.push("selected");

        const topText = day.isLeave ? "Leave" : `Day ${day.studyDayNum}`;
        const dotBadge = day.isToday ? "<span>●</span>" : "";

        return `<button type="button" class="${cls.join(" ")}" data-cal-date="${escapeHtml(day.dateStr)}">
          <div class="cal-day-top"><span>${escapeHtml(topText)}</span>${dotBadge}</div>
          <div class="cal-day-date">${escapeHtml(day.shortDate)}</div>
          <div class="cal-day-status">${escapeHtml(day.statusLabel)}</div>
        </button>`;
      }).join("");
    }

    if (els.selectedDayPanel) {
      const sel = schedule.dayByDate.get(state.selectedDate);
      if (!sel) {
        els.selectedDayPanel.innerHTML = `<p class="muted">Select a day from the calendar above.</p>`;
        return;
      }

      const studyDayBtn = sel.tasks.length
        ? `<button type="button" class="btn sm primary" id="studySelectedSwipeBtn">📱 Swipe Day ${sel.studyDayNum}</button>`
        : "";

      els.selectedDayPanel.innerHTML = `
        <div class="today-header-top">
          <div>
            <span class="kicker">Study Day ${sel.studyDayNum}</span>
            <h3 style="margin:2px 0;">${escapeHtml(sel.fullDate)}</h3>
            <p class="muted">Status: <strong>${escapeHtml(sel.statusLabel)}</strong></p>
          </div>
          <div class="today-cta-row">
            ${studyDayBtn}
          </div>
        </div>
        <div class="task-list" style="padding:12px 0 0;">${sel.tasks.map((t) => buildTaskCardHtml(t, schedule)).join("")}</div>
      `;

      const studyBtn = $("#studySelectedSwipeBtn");
      if (studyBtn) {
        studyBtn.addEventListener("click", () => {
          state.todaySwipeOverride = true;
          state.todayFocus = {
            label: `Day ${sel.studyDayNum} · ${sel.shortDate} (${sel.tasks.length} Qs)`,
            taskIds: sel.tasks.map((t) => t.id)
          };
          switchView("today");
          renderAll();
          if (els.todaySwipeFeed) els.todaySwipeFeed.scrollTop = 0;
        });
      }
    }
  }

  function getV6GrillTasks() {
    return [...ALL_TASKS]
      .filter((t) => (t.tags || []).includes("v6_grill") || (t.tags || []).includes("v6"))
      .sort((a, b) => {
        const ag = (a.tags || []).includes("v6_grill") ? 0 : 1;
        const bg = (b.tags || []).includes("v6_grill") ? 0 : 1;
        if (ag !== bg) return ag - bg;
        return (TIER_WEIGHT[a.tier] || 2) - (TIER_WEIGHT[b.tier] || 2);
      });
  }

  function renderStoriesView(schedule) {
    if (els.v6SpecsHost) {
      els.v6SpecsHost.innerHTML = V6_SPECS.map((sp) => `
        <div class="v6-spec-card">
          <div class="v6-spec-lbl">${escapeHtml(sp.label)}</div>
          <div class="v6-spec-val">${escapeHtml(sp.value)}</div>
        </div>
      `).join("");
    }
    if (els.storiesContainer) {
      els.storiesContainer.innerHTML = STORIES.map((st) => {
        const pts = (st.points || []).map((pt) => `<li>${escapeHtml(pt)}</li>`).join("");
        return `<article class="story-card">
          <h3>${escapeHtml(st.title || "")}</h3>
          <div class="story-meta">${escapeHtml(st.meta || "")}</div>
          <ul>${pts}</ul>
        </article>`;
      }).join("");
    }
    if (els.v6GrillHost) {
      const grillTasks = getV6GrillTasks();
      const done = grillTasks.filter((t) => state.completed.has(t.id)).length;
      if (els.v6GrillCount) {
        els.v6GrillCount.textContent = `${done}/${grillTasks.length} Done`;
      }
      els.v6GrillHost.innerHTML = grillTasks.map((t, idx) =>
        buildTaskCardHtml(t, schedule, { forceOpen: idx < 2 })
      ).join("");
    }
  }

  function buildMockPool() {
    const cat = els.mockCategory ? els.mockCategory.value : "all";
    const pool = PRIORITY_TASKS.filter((t) => {
      if (cat && cat.startsWith("mod:")) return t.moduleId === cat.slice(4);
      if (cat === "p1" || cat === "p2" || cat === "p3") return t.tier === cat;
      if (cat === "pending") return !state.completed.has(t.id);
      if (cat === "r2") return t.round === "r2";
      return true;
    });
    state.mockPool = pool.length ? pool : PRIORITY_TASKS;
    if (state.mockIdx >= state.mockPool.length) state.mockIdx = 0;
  }

  function renderMockView(schedule) {
    if (!els.mockCardHost) return;
    buildMockPool();
    const task = state.mockPool[state.mockIdx];
    if (!task) return;

    const dayInfo = schedule.taskToDay.get(task.id);
    const isDone = state.completed.has(task.id);

    els.mockCardHost.innerHTML = `
      <article class="mock-card">
        <div class="task-badges" style="justify-content:space-between;margin-bottom:8px;">
          <div style="display:flex;gap:5px;flex-wrap:wrap;">
            ${getTierBadgeHtml(task.tier)}
            <span class="badge ${task.round === "r1" ? "b-r1" : "b-r2"}">${task.round === "r1" ? "Round 1" : "Round 2"}</span>
            ${dayInfo && dayInfo.studyDayNum ? `<span class="badge b-day">Day ${dayInfo.studyDayNum} · ${escapeHtml(dayInfo.shortDate)}</span>` : ""}
          </div>
          <span class="muted">Card ${state.mockIdx + 1} / ${state.mockPool.length}</span>
        </div>
        <h3 style="margin:0 0 4px;">${escapeHtml(task.title)}</h3>
        <p class="muted" style="margin-bottom:10px;">${escapeHtml(task.moduleTitle)}</p>

        ${!state.mockFlipped ? `<div class="intuition-box"><p style="margin:0;">Dictate your answer aloud first, then tap <strong>Reveal Answer</strong> below.</p></div>` : ""}

        <div class="mock-answer ${state.mockFlipped ? "visible" : ""}">
          ${buildFullAnswerSectionsHtml(task)}
        </div>

        <div class="mock-footer">
          <button type="button" class="btn primary" id="flipMockBtn">
            ${state.mockFlipped ? "Hide Answer" : "Reveal Answer"}
          </button>
          <button type="button" class="btn" data-check-task="${escapeHtml(task.id)}">
            ${isDone ? "✓ Marked Done" : "✓ Mark Done"}
          </button>
        </div>
      </article>
    `;

    const flipBtn = $("#flipMockBtn");
    if (flipBtn) {
      flipBtn.addEventListener("click", () => {
        state.mockFlipped = !state.mockFlipped;
        renderMockView(buildSchedule());
      });
    }
  }

  function applyTheme() {
    document.body.classList.toggle("dark", state.theme === "dark");
    if (els.themeToggle) {
      els.themeToggle.innerHTML = state.theme === "dark"
        ? `☀️<span class="hide-mobile"> Light</span>`
        : `🌙<span class="hide-mobile"> Dark</span>`;
    }
  }

  function applyActiveView() {
    VIEW_ORDER.forEach((v) => {
      const panel = $(`#view-${v}`);
      if (panel) panel.classList.toggle("active", state.view === v);
    });
    $$("#topNavTabs .nav-tab").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.view === state.view);
    });
    $$("#igBottomNav .ig-tab").forEach((btn) => {
      btn.classList.toggle("active", btn.dataset.view === state.view);
    });
  }

  function renderAll() {
    const schedule = buildSchedule();
    applyTheme();
    applyActiveView();
    renderTodayView(schedule);
    renderTopicBank(schedule);
    renderCalendarView(schedule);
    renderStoriesView(schedule);
    renderMockView(schedule);
    renderTopBarAndMeta(schedule); // last so todayHeaderCard height is known for exact swipe shell sizing!
  }

  // ---------------------------------------------------------
  // Actions & Navigation
  // ---------------------------------------------------------
  function switchView(viewName) {
    if (!VIEW_ORDER.includes(viewName)) return;
    state.view = viewName;
    saveState();
    applyActiveView();
    renderTopBarAndMeta(buildSchedule());
    window.scrollTo({ top: 0, behavior: "smooth" });
  }

  function openTodaySwipeAtTask(taskId) {
    state.todaySwipeOverride = true;
    const task = TASK_MAP.get(taskId);
    const mod = MODULES.find((m) => m.id === (task && task.moduleId));
    const ordered = mod ? [...mod.tasks].sort((a, b) => (TIER_WEIGHT[a.tier] || 2) - (TIER_WEIGHT[b.tier] || 2)) : [task];
    state.todayFocus = task ? {
      label: mod ? `${mod.title} (${ordered.length} Qs)` : task.title,
      taskIds: ordered.map((t) => t.id)
    } : null;
    switchView("today");
    renderAll();
    const slide = els.todaySwipeFeed
      ? els.todaySwipeFeed.querySelector(`.reel-slide[data-task-id="${CSS.escape(taskId)}"]`)
      : null;
    if (slide) slide.scrollIntoView({ behavior: "smooth", block: "start" });
  }

  function openTopicInTodaySwipe(modId) {
    const mod = MODULES.find((m) => m.id === modId);
    if (!mod) return;
    const ordered = [...(mod.tasks || [])].sort((a, b) => (TIER_WEIGHT[a.tier] || 2) - (TIER_WEIGHT[b.tier] || 2));
    state.todaySwipeOverride = true;
    state.todayFocus = {
      label: `${mod.title} (${ordered.length} Qs)`,
      taskIds: ordered.map((t) => t.id)
    };
    switchView("today");
    renderAll();
    if (els.todaySwipeFeed) els.todaySwipeFeed.scrollTop = 0;
  }

  function toggleTaskDone(taskId) {
    if (!taskId) return;
    if (state.completed.has(taskId)) state.completed.delete(taskId);
    else state.completed.add(taskId);
    saveState();
    renderAll();
  }

  function toggleLeaveDate(dateStr) {
    if (!dateStr) return;
    if (state.leaveDays.has(dateStr)) state.leaveDays.delete(dateStr);
    else state.leaveDays.add(dateStr);
    saveState();
    renderAll();
  }

  function exportProgressJson() {
    const payload = JSON.stringify({
      exportedAt: new Date().toISOString(),
      startDate: START_DATE,
      completed: Array.from(state.completed),
      leaveDays: Array.from(state.leaveDays)
    }, null, 2);
    const blob = new Blob([payload], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `de_prep_backup_${todayLocalStr()}.json`;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(url);
  }

  function handleImportFile(file) {
    if (!file) return;
    const reader = new FileReader();
    reader.onload = () => {
      try {
        const obj = JSON.parse(String(reader.result || "{}"));
        if (Array.isArray(obj.completed)) state.completed = new Set(obj.completed);
        if (Array.isArray(obj.leaveDays)) state.leaveDays = new Set(obj.leaveDays);
        saveState();
        renderAll();
      } catch (_) {
        window.alert("Invalid backup JSON file.");
      }
    };
    reader.readAsText(file);
  }

  // ---------------------------------------------------------
  // Event Listeners
  // ---------------------------------------------------------
  document.addEventListener("click", (e) => {
    const target = e.target;

    const navBtn = target.closest("[data-view]");
    if (navBtn) {
      switchView(navBtn.dataset.view);
      return;
    }

    const checkEl = target.closest("[data-check-task]");
    if (checkEl) {
      e.stopPropagation();
      toggleTaskDone(checkEl.dataset.checkTask);
      return;
    }

    const toggleEl = target.closest("[data-toggle-task]");
    if (toggleEl) {
      const id = toggleEl.dataset.toggleTask;
      if (state.openTasks.has(id)) state.openTasks.delete(id);
      else state.openTasks.add(id);
      const card = toggleEl.closest(".task-card");
      if (card) {
        card.classList.toggle("open", state.openTasks.has(id));
        const arrow = card.querySelector(".toggle-arrow");
        if (arrow) arrow.textContent = state.openTasks.has(id) ? "Hide ▲" : "Study ▼";
      }
      return;
    }

    const copyBtn = target.closest("[data-copy-task]");
    if (copyBtn) {
      e.stopPropagation();
      const task = TASK_MAP.get(copyBtn.dataset.copyTask);
      if (task && task.code) copyText(task.code, copyBtn);
      return;
    }

    const railCopy = target.closest("[data-rail-copy]");
    if (railCopy) {
      const task = TASK_MAP.get(railCopy.dataset.railCopy);
      if (!task) return;
      const text = task.code ? `${task.spoken}\n\n${task.code}` : task.spoken;
      copyText(text, railCopy);
      return;
    }

    const stepBtn = target.closest("[data-reel-step]");
    if (stepBtn && els.todaySwipeFeed) {
      const fromIdx = Number(stepBtn.dataset.fromIdx || 0);
      const delta = Number(stepBtn.dataset.reelStep || 0);
      const slides = Array.from(els.todaySwipeFeed.querySelectorAll(".reel-slide"));
      const nextIdx = Math.max(0, Math.min(slides.length - 1, fromIdx + delta));
      if (slides[nextIdx]) slides[nextIdx].scrollIntoView({ behavior: "smooth", block: "start" });
      return;
    }

    const openSwipeBtn = target.closest("[data-open-today-swipe]");
    if (openSwipeBtn) {
      openTodaySwipeAtTask(openSwipeBtn.dataset.openTodaySwipe);
      return;
    }

    const swipeTopicBtn = target.closest("[data-swipe-topic]");
    if (swipeTopicBtn) {
      openTopicInTodaySwipe(swipeTopicBtn.dataset.swipeTopic);
      return;
    }

    const jumpMod = target.closest("[data-jump-mod]");
    if (jumpMod) {
      const sec = $(`#mod-${CSS.escape(jumpMod.dataset.jumpMod)}`);
      if (sec) sec.scrollIntoView({ behavior: "smooth", block: "start" });
      return;
    }

    const calBtn = target.closest("[data-cal-date]");
    if (calBtn) {
      state.selectedDate = calBtn.dataset.calDate;
      saveState();
      renderCalendarView(buildSchedule());
      return;
    }

    const leaveBtn = target.closest("[data-toggle-leave]");
    if (leaveBtn) {
      toggleLeaveDate(leaveBtn.dataset.toggleLeave);
      return;
    }
  });

  if (els.delayAlertBtn) {
    els.delayAlertBtn.addEventListener("click", () => switchView("calendar"));
  }

  function handleToggleTodaySwipe() {
    state.todaySwipeOverride = !isTodaySwipeActive();
    saveState();
    switchView("today");
    renderAll();
  }

  if (els.todaySwipeToggleBtn) els.todaySwipeToggleBtn.addEventListener("click", handleToggleTodaySwipe);
  if (els.toggleTodayModeBtn) els.toggleTodayModeBtn.addEventListener("click", handleToggleTodaySwipe);

  if (els.themeToggle) {
    els.themeToggle.addEventListener("click", () => {
      state.theme = state.theme === "dark" ? "light" : "dark";
      saveState();
      applyTheme();
    });
  }

  if (els.backToTodayBtn) {
    els.backToTodayBtn.addEventListener("click", () => {
      state.todayFocus = null;
      renderAll();
      if (els.todaySwipeFeed) els.todaySwipeFeed.scrollTop = 0;
    });
  }

  if (els.resetProgressBtn) {
    els.resetProgressBtn.addEventListener("click", () => {
      if (window.confirm("Reset all completed progress?")) {
        state.completed.clear();
        state.leaveDays.clear();
        state.todayFocus = null;
        saveState();
        renderAll();
      }
    });
  }

  if (els.exportBtn) els.exportBtn.addEventListener("click", exportProgressJson);
  if (els.exportBtnMobile) els.exportBtnMobile.addEventListener("click", exportProgressJson);
  if (els.importInput) {
    els.importInput.addEventListener("change", (e) => {
      handleImportFile(e.target.files[0]);
      e.target.value = "";
    });
  }
  if (els.importInputMobile) {
    els.importInputMobile.addEventListener("change", (e) => {
      handleImportFile(e.target.files[0]);
      e.target.value = "";
    });
  }

  // Focus reset when switching back manually? Keep back button explicit above.

  if (els.searchInput) {
    els.searchInput.addEventListener("input", (e) => {
      state.search = e.target.value || "";
      renderTopicBank(buildSchedule());
    });
  }

  if (els.filterPills) {
    els.filterPills.addEventListener("click", (e) => {
      const pill = e.target.closest(".pill[data-filter]");
      if (!pill) return;
      state.classicFilter = pill.dataset.filter;
      $$("#filterPills .pill").forEach((p) => p.classList.toggle("active", p === pill));
      renderTopicBank(buildSchedule());
    });
  }

  if (els.expandAllBtn) {
    els.expandAllBtn.addEventListener("click", () => {
      ALL_TASKS.forEach((t) => state.openTasks.add(t.id));
      renderTopicBank(buildSchedule());
    });
  }

  if (els.collapseAllBtn) {
    els.collapseAllBtn.addEventListener("click", () => {
      state.openTasks.clear();
      renderTopicBank(buildSchedule());
    });
  }

  if (els.swipeV6GrillBtn) {
    els.swipeV6GrillBtn.addEventListener("click", () => {
      const grillTasks = getV6GrillTasks();
      state.todaySwipeOverride = true;
      state.todayFocus = {
        label: `Resume v6 Grill Q&As (${grillTasks.length} Qs)`,
        taskIds: grillTasks.map((t) => t.id)
      };
      switchView("today");
      renderAll();
      if (els.todaySwipeFeed) els.todaySwipeFeed.scrollTop = 0;
    });
  }

  if (els.mockCategory) {
    els.mockCategory.addEventListener("change", () => {
      state.mockIdx = 0;
      state.mockFlipped = false;
      renderMockView(buildSchedule());
    });
  }

  if (els.nextCardBtn) {
    els.nextCardBtn.addEventListener("click", () => {
      buildMockPool();
      if (state.mockPool.length > 1) {
        state.mockIdx = Math.floor(Math.random() * state.mockPool.length);
      }
      state.mockFlipped = false;
      renderMockView(buildSchedule());
    });
  }

  let resizeTimer = null;
  window.addEventListener("resize", () => {
    clearTimeout(resizeTimer);
    resizeTimer = setTimeout(() => {
      renderTopBarAndMeta(buildSchedule());
    }, 150);
  });

  // Left/Right Touch Swipe Across Menus (Ignores horizontal code/diagram/chip scrolls)
  if (els.mainViewport) {
    let touchStartX = 0;
    let touchStartY = 0;
    let touchBlocked = false;

    els.mainViewport.addEventListener("touchstart", (e) => {
      if (e.touches.length !== 1) {
        touchBlocked = true;
        return;
      }
      const target = e.target;
      touchBlocked = Boolean(
        target.closest("pre, .code-wrap, .diagram-box, .reels-top-stories, input, select, textarea")
      );
      touchStartX = e.touches[0].clientX;
      touchStartY = e.touches[0].clientY;
    }, { passive: true });

    els.mainViewport.addEventListener("touchend", (e) => {
      if (touchBlocked || !e.changedTouches.length) return;
      const dx = e.changedTouches[0].clientX - touchStartX;
      const dy = e.changedTouches[0].clientY - touchStartY;

      if (Math.abs(dx) > 70 && Math.abs(dx) > Math.abs(dy) * 1.65) {
        const curIdx = VIEW_ORDER.indexOf(state.view);
        if (dx < 0 && curIdx < VIEW_ORDER.length - 1) switchView(VIEW_ORDER[curIdx + 1]);
        else if (dx > 0 && curIdx > 0) switchView(VIEW_ORDER[curIdx - 1]);
      }
    }, { passive: true });
  }

  // Keyboard Up/Down inside Today Swipe mode
  document.addEventListener("keydown", (e) => {
    if (e.target.closest("input, textarea, select")) return;
    if (state.view === "today" && isTodaySwipeActive() && els.todaySwipeFeed) {
      if (e.key === "ArrowDown" || e.key === "ArrowUp") {
        const slides = Array.from(els.todaySwipeFeed.querySelectorAll(".reel-slide"));
        if (!slides.length) return;
        const scrollTop = els.todaySwipeFeed.scrollTop;
        let cur = 0;
        let minDiff = Infinity;
        slides.forEach((s, idx) => {
          const diff = Math.abs(s.offsetTop - scrollTop);
          if (diff < minDiff) { minDiff = diff; cur = idx; }
        });
        const next = e.key === "ArrowDown"
          ? Math.min(slides.length - 1, cur + 1)
          : Math.max(0, cur - 1);
        if (slides[next]) {
          e.preventDefault();
          slides[next].scrollIntoView({ behavior: "smooth", block: "start" });
        }
      }
    }
  });

  renderAll();
})();
