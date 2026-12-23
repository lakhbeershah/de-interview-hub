(function () {
  "use strict";

  const MODULES = [
    ...(window.PREP_MODULES_PART1 || []),
    ...(window.PREP_MODULES_PART2 || []),
  ];
  const STORIES = window.V6_STORIES || [];
  const STORAGE_KEY = "de_prep_hub_v6_done";
  const THEME_KEY = "de_prep_hub_v6_theme";

  let completed = loadSet(STORAGE_KEY);
  let activeFilter = "all";
  let searchQuery = "";
  let currentMockTask = null;

  const $ = (sel) => document.querySelector(sel);
  const $$ = (sel) => Array.from(document.querySelectorAll(sel));

  function loadSet(key) {
    try {
      const raw = localStorage.getItem(key);
      return new Set(raw ? JSON.parse(raw) : []);
    } catch (_) {
      return new Set();
    }
  }

  function saveSet() {
    try {
      localStorage.setItem(STORAGE_KEY, JSON.stringify([...completed]));
    } catch (_) {}
  }

  function esc(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function allTasks() {
    const out = [];
    for (const m of MODULES) {
      for (const t of m.tasks) out.push({ ...t, moduleId: m.id, moduleTitle: m.title });
    }
    return out;
  }

  function matchesFilter(task, filterName, query) {
    if (filterName === "r1" && task.round !== "r1") return false;
    if (filterName === "r2" && task.round !== "r2") return false;
    if (filterName === "python" && !(task.tags || []).includes("python")) return false;
    if (filterName === "v6" && !(task.tags || []).includes("v6")) return false;
    if (filterName === "pending" && completed.has(task.id)) return false;

    if (query) {
      const hay = [
        task.title,
        task.spoken,
        (task.intuition || []).join(" "),
        task.code || "",
        task.trap || "",
      ]
        .join(" ")
        .toLowerCase();
      if (!hay.includes(query)) return false;
    }
    return true;
  }

  function updateGlobalProgress() {
    const tasks = allTasks();
    const total = tasks.length;
    const done = tasks.filter((t) => completed.has(t.id)).length;
    const pct = total ? Math.round((done / total) * 100) : 0;

    $("#doneCount").textContent = done;
    $("#totalCount").textContent = total;
    $("#overallPct").textContent = `${pct}%`;
    $("#overallFill").style.width = `${pct}%`;

    const msgEl = $("#streakMsg");
    if (done === 0) msgEl.textContent = "Daily Goal: Tick 3 sub-tasks (15–25 min each)";
    else if (pct < 35) msgEl.textContent = `${done} done — Keep building momentum!`;
    else if (pct < 75) msgEl.textContent = `${done} done (${pct}%) — Round 1 Ready Track`;
    else if (pct < 100) msgEl.textContent = `${done} done (${pct}%) — Final Mock Sprint Mode`;
    else msgEl.textContent = "100% Complete — Ready to Crack Round 1 & 2!";
  }

  function renderSidebar() {
    const list = $("#moduleNavList");
    list.innerHTML = MODULES.map((m) => {
      const total = m.tasks.length;
      const done = m.tasks.filter((t) => completed.has(t.id)).length;
      const isDone = done === total && total > 0;
      return `
        <li>
          <button type="button" class="module-nav-btn ${isDone ? "done" : ""}" data-jump="${esc(m.id)}">
            <div>
              <span class="mod-nav-title">${esc(m.title)}</span>
              <span class="mod-nav-meta">${esc(m.week)}</span>
            </div>
            <span class="mod-count">${done}/${total}</span>
          </button>
        </li>`;
    }).join("");

    $$("[data-jump]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const target = document.getElementById("mod-" + btn.dataset.jump);
        if (target) target.scrollIntoView({ behavior: "smooth", block: "start" });
      });
    });
  }

  function renderLessonBody(t) {
    const bullets = (t.intuition || []).map((item) => `<li>${item}</li>`).join("");
    const codeBlock = t.code
      ? `<div class="code-wrap">
          <div class="code-top">
            <span>${esc(t.codeLang || "Code")}</span>
            <button class="copy-btn" type="button" data-copy>Copy Code</button>
          </div>
          <pre><code>${esc(t.code)}</code></pre>
        </div>`
      : "";

    return `
      <div class="spoken-box">
        <div class="lesson-label">Speak This Out Loud (Interview Answer)</div>
        <div>${esc(t.spoken)}</div>
      </div>
      <div class="intuition-box">
        <div class="lesson-label">Zero-Video Step-by-Step Intuition &amp; Dry Run</div>
        <ul>${bullets}</ul>
      </div>
      ${codeBlock}
      <div class="trap-box">
        <strong>Watch Out:</strong> ${esc(t.trap)}
      </div>
    `;
  }

  function renderModules() {
    const host = $("#modulesContainer");
    const q = searchQuery.trim().toLowerCase();
    const openIds = new Set($$(".task-card.open").map((el) => el.dataset.taskId));

    const htmlParts = [];
    for (const m of MODULES) {
      const visibleTasks = m.tasks.filter((t) => matchesFilter(t, activeFilter, q));
      if (!visibleTasks.length) continue;

      const doneInMod = m.tasks.filter((t) => completed.has(t.id)).length;
      const cardsHtml = visibleTasks
        .map((t) => {
          const isDone = completed.has(t.id);
          const isOpen = openIds.has(t.id);
          const roundBadge =
            t.round === "r1"
              ? `<span class="badge b-r1">Round 1</span>`
              : `<span class="badge b-r2">Round 2</span>`;
          const v6Badge = (t.tags || []).includes("v6")
            ? `<span class="badge b-v6">v6 Resume</span>`
            : "";
          const pyBadge = (t.tags || []).includes("python")
            ? `<span class="badge b-r2">Python Coding</span>`
            : "";

          return `
            <article class="task-card ${isDone ? "completed" : ""} ${isOpen ? "open" : ""}" data-task-id="${esc(t.id)}">
              <div class="task-head" data-toggle="${esc(t.id)}">
                <input class="task-check" type="checkbox" data-check="${esc(t.id)}" ${isDone ? "checked" : ""} aria-label="Mark ${esc(t.title)} complete" />
                <div class="task-head-main">
                  <div class="task-badges">
                    ${roundBadge}${v6Badge}${pyBadge}
                    <span class="badge b-time">⏱ ${esc(t.mins)}</span>
                  </div>
                  <h3 class="task-title">${esc(t.title)}</h3>
                </div>
                <span class="toggle-arrow">${isOpen ? "Hide ▲" : "Study ▼"}</span>
              </div>
              <div class="task-body">
                ${renderLessonBody(t)}
                <div class="task-actions">
                  <button class="btn primary sm" type="button" data-complete-next="${esc(t.id)}">
                    ${isDone ? "Completed ✓ (Next →)" : "Mark Complete & Next →"}
                  </button>
                </div>
              </div>
            </article>`;
        })
        .join("");

      htmlParts.push(`
        <section class="module-block" id="mod-${esc(m.id)}">
          <div class="module-header">
            <div>
              <div class="module-kicker">${esc(m.week)}</div>
              <h2 class="module-title">${esc(m.title)}</h2>
              <p class="module-goal">${esc(m.goal)}</p>
            </div>
            <div class="module-prog-box">
              <div class="module-prog-text">${doneInMod} / ${m.tasks.length} Done</div>
            </div>
          </div>
          <div class="task-list">${cardsHtml}</div>
        </section>`);
    }

    host.innerHTML = htmlParts.length
      ? htmlParts.join("")
      : `<div class="story-card"><h3>No matching sub-tasks</h3><p>Try clearing the search box or switching the filter pill to <strong>All</strong>.</p></div>`;

    wireTaskEvents();
    renderSidebar();
    updateGlobalProgress();
  }

  function wireTaskEvents() {
    $$("[data-check]").forEach((cb) => {
      cb.addEventListener("click", (e) => e.stopPropagation());
      cb.addEventListener("change", () => {
        const id = cb.dataset.check;
        if (cb.checked) completed.add(id);
        else completed.delete(id);
        saveSet();
        renderModules();
      });
    });

    $$("[data-toggle]").forEach((head) => {
      head.addEventListener("click", (e) => {
        if (e.target.matches("[data-check]")) return;
        const card = head.closest(".task-card");
        card.classList.toggle("open");
        const arrow = card.querySelector(".toggle-arrow");
        if (arrow) arrow.textContent = card.classList.contains("open") ? "Hide ▲" : "Study ▼";
      });
    });

    $$("[data-complete-next]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const id = btn.dataset.completeNext;
        completed.add(id);
        saveSet();
        const cards = $$(".task-card");
        const idx = cards.findIndex((c) => c.dataset.taskId === id);
        const nextCard = idx >= 0 && idx + 1 < cards.length ? cards[idx + 1] : null;
        const nextId = nextCard ? nextCard.dataset.taskId : null;
        renderModules();
        if (nextId) {
          const el = document.querySelector(`.task-card[data-task-id="${nextId}"]`);
          if (el) {
            el.classList.add("open");
            const arrow = el.querySelector(".toggle-arrow");
            if (arrow) arrow.textContent = "Hide ▲";
            el.scrollIntoView({ behavior: "smooth", block: "center" });
          }
        }
      });
    });

    $$("[data-copy]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        const codeText = btn.closest(".code-wrap").querySelector("code").textContent;
        try {
          await navigator.clipboard.writeText(codeText);
          btn.textContent = "Copied ✓";
          setTimeout(() => (btn.textContent = "Copy Code"), 1500);
        } catch (_) {
          btn.textContent = "Copy failed";
        }
      });
    });
  }

  function renderStories() {
    $("#storiesContainer").innerHTML = STORIES.map(
      (s) => `
      <article class="story-card">
        <h3>${esc(s.title)}</h3>
        <div class="story-meta">${esc(s.meta)}</div>
        <ul>${s.points.map((p) => `<li>${esc(p)}</li>`).join("")}</ul>
      </article>`
    ).join("");
  }

  function pickMockCard() {
    const filter = $("#mockCategory").value;
    const pool = allTasks().filter((t) => matchesFilter(t, filter, ""));
    const host = $("#mockCardHost");

    if (!pool.length) {
      host.innerHTML = `<p>No questions match this filter right now (great job if everything is completed!).</p>`;
      return;
    }
    let chosen = pool[Math.floor(Math.random() * pool.length)];
    if (pool.length > 1 && currentMockTask && chosen.id === currentMockTask.id) {
      chosen = pool[(pool.indexOf(chosen) + 1) % pool.length];
    }
    currentMockTask = chosen;

    const roundLabel = chosen.round === "r1" ? "Round 1 · Theory / Concepts" : "Round 2 · Coding / Architecture";
    host.innerHTML = `
      <div class="task-badges">
        <span class="badge ${chosen.round === "r1" ? "b-r1" : "b-r2"}">${roundLabel}</span>
        <span class="badge b-time">${esc(chosen.moduleTitle)}</span>
      </div>
      <h3 style="margin: 10px 0 6px; font-size: 1.12rem;">${esc(chosen.title)}</h3>
      <p class="muted">Pause for 45–60 seconds and speak your answer aloud (or trace the code on paper) before revealing.</p>
      <div class="mock-footer">
        <button class="btn primary" id="revealMockBtn" type="button">Reveal Answer &amp; Code</button>
        <button class="btn" id="markMockDoneBtn" type="button">${completed.has(chosen.id) ? "Completed ✓" : "Mark Topic Mastered ✓"}</button>
      </div>
      <div id="mockAnswer" class="mock-answer">
        ${renderLessonBody(chosen)}
      </div>
    `;

    $("#revealMockBtn").addEventListener("click", () => {
      $("#mockAnswer").classList.toggle("visible");
      $("#revealMockBtn").textContent = $("#mockAnswer").classList.contains("visible")
        ? "Hide Answer"
        : "Reveal Answer & Code";
    });
    $("#markMockDoneBtn").addEventListener("click", () => {
      completed.add(chosen.id);
      saveSet();
      renderModules();
      $("#markMockDoneBtn").textContent = "Mastered ✓";
    });
    $$("#mockCardHost [data-copy]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        const codeText = btn.closest(".code-wrap").querySelector("code").textContent;
        try {
          await navigator.clipboard.writeText(codeText);
          btn.textContent = "Copied ✓";
          setTimeout(() => (btn.textContent = "Copy Code"), 1500);
        } catch (_) {}
      });
    });
  }

  function initTheme() {
    const saved = localStorage.getItem(THEME_KEY);
    if (saved === "dark") document.body.classList.add("dark");
    const updateLabel = () => {
      $("#themeToggle").textContent = document.body.classList.contains("dark") ? "☀ Light" : "🌙 Dark";
    };
    updateLabel();
    $("#themeToggle").addEventListener("click", () => {
      document.body.classList.toggle("dark");
      localStorage.setItem(THEME_KEY, document.body.classList.contains("dark") ? "dark" : "light");
      updateLabel();
    });
  }

  function initControls() {
    $$(".nav-tab").forEach((tab) => {
      tab.addEventListener("click", () => {
        $$(".nav-tab").forEach((t) => t.classList.remove("active"));
        $$(".view").forEach((v) => v.classList.remove("active"));
        tab.classList.add("active");
        $("#view-" + tab.dataset.view).classList.add("active");
        if (tab.dataset.view === "mock" && !currentMockTask) pickMockCard();
      });
    });

    $$("#filterPills .pill").forEach((pill) => {
      pill.addEventListener("click", () => {
        $$("#filterPills .pill").forEach((p) => p.classList.remove("active"));
        pill.classList.add("active");
        activeFilter = pill.dataset.filter;
        renderModules();
      });
    });

    $("#searchInput").addEventListener("input", (e) => {
      searchQuery = e.target.value;
      renderModules();
    });

    $("#expandAllBtn").addEventListener("click", () => {
      $$(".task-card").forEach((c) => {
        c.classList.add("open");
        const arrow = c.querySelector(".toggle-arrow");
        if (arrow) arrow.textContent = "Hide ▲";
      });
    });

    $("#collapseAllBtn").addEventListener("click", () => {
      $$(".task-card").forEach((c) => {
        c.classList.remove("open");
        const arrow = c.querySelector(".toggle-arrow");
        if (arrow) arrow.textContent = "Study ▼";
      });
    });

    $("#resetProgressBtn").addEventListener("click", () => {
      if (confirm("Reset all checked sub-tasks back to 0%?")) {
        completed.clear();
        saveSet();
        renderModules();
      }
    });

    $("#exportBtn").addEventListener("click", () => {
      const payload = { exportedAt: new Date().toISOString(), completed: [...completed] };
      const blob = new Blob([JSON.stringify(payload, null, 2)], { type: "application/json" });
      const a = document.createElement("a");
      a.href = URL.createObjectURL(blob);
      a.download = "de-prep-progress.json";
      a.click();
    });

    $("#importInput").addEventListener("change", (e) => {
      const file = e.target.files[0];
      if (!file) return;
      const reader = new FileReader();
      reader.onload = () => {
        try {
          const data = JSON.parse(reader.result);
          if (Array.isArray(data.completed)) {
            completed = new Set(data.completed);
            saveSet();
            renderModules();
            alert(`Restored ${completed.size} completed sub-tasks!`);
          }
        } catch (_) {
          alert("Invalid backup JSON file.");
        }
      };
      reader.readAsText(file);
    });

    $("#nextCardBtn").addEventListener("click", pickMockCard);
    $("#mockCategory").addEventListener("change", pickMockCard);
  }

  initTheme();
  initControls();
  renderModules();
  renderStories();
})();
