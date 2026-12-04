import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import process from "node:process";
import { fileURLToPath } from "node:url";
import { chromium } from "@playwright/test";
import {
  JOBS_CACHE_DB,
  JOBS_CACHE_DB_VERSION,
  JOBS_CACHE_KEY,
  JOBS_CACHE_STORE,
  JOBS_SEEN_STORE
} from "../frontend/jobs/app/cache.js";

// ponytail: single-purpose measurement driver; promote into perf_complete only
// if container Jobs boot needs recurring benchmarking beyond acceptance runs.

const LIGHT_FEED_RE = /\/data\/jobs-unified-light\.json(?:\?|$)/;

// The full feed is the first paint since 0.3.034; only the desktop report
// probe and the two Ops calls are forbidden before interactive.
const FORBIDDEN_INITIAL = [
  { label: "jobs-fetch-report.json", re: /\/data\/jobs-fetch-report\.json(?:\?|$)/ },
  { label: "/ops/task-state", re: /\/ops\/task-state\?/ },
  { label: "/ops/dashboard-health", re: /\/ops\/dashboard-health\?/ }
];

const BOOT_GRACE_MS = 2500;
const BOOT_TIMEOUT_MS = 90_000;
const SEED_ROW_FLOOR = 5_000;

function parseArgs(argv) {
  const args = { baseUrl: "http://127.0.0.1:8877", mode: "cold", outDir: "_out/perf-traces" };
  for (let i = 0; i < argv.length; i += 1) {
    if (argv[i] === "--base-url") args.baseUrl = argv[++i];
    else if (argv[i] === "--mode") args.mode = argv[++i];
    else if (argv[i] === "--out-dir") args.outDir = argv[++i];
  }
  if (!["cold", "warm", "nav"].includes(args.mode)) {
    throw new Error(`Unknown mode: ${args.mode} (expected cold|warm|nav)`);
  }
  return args;
}

const PERF_INIT_SNIPPET = () => {
  window.__baluffoPerf = { longTasks: [], shifts: [], lcp: [] };
  try {
    new PerformanceObserver(list => {
      for (const entry of list.getEntries()) {
        window.__baluffoPerf.longTasks.push({
          startTime: Math.round(entry.startTime),
          duration: Math.round(entry.duration)
        });
      }
    }).observe({ type: "longtask", buffered: true });
    new PerformanceObserver(list => {
      for (const entry of list.getEntries()) {
        window.__baluffoPerf.shifts.push({
          startTime: Math.round(entry.startTime),
          value: Number(entry.value.toFixed(5)),
          hadRecentInput: Boolean(entry.hadRecentInput),
          sources: (entry.sources || []).map(source => {
            const node = source.node;
            const describe = el => el
              ? `${el.tagName?.toLowerCase() || "?"}${el.id ? `#${el.id}` : ""}${el.className && typeof el.className === "string" ? `.${el.className.split(" ")[0]}` : ""}`
              : "?";
            return {
              node: describe(node),
              previous: source.previousRect ? `${Math.round(source.previousRect.width)}x${Math.round(source.previousRect.height)}@y${Math.round(source.previousRect.y)}` : "",
              current: source.currentRect ? `${Math.round(source.currentRect.width)}x${Math.round(source.currentRect.height)}@y${Math.round(source.currentRect.y)}` : ""
            };
          })
        });
      }
    }).observe({ type: "layout-shift", buffered: true });
    new PerformanceObserver(list => {
      for (const entry of list.getEntries()) {
        window.__baluffoPerf.lcp.push({
          startTime: Math.round(entry.startTime),
          size: entry.size,
          element: entry.element ? `${entry.element.tagName.toLowerCase()}${entry.element.className ? `.${String(entry.element.className).split(" ")[0]}` : ""}` : ""
        });
      }
    }).observe({ type: "largest-contentful-paint", buffered: true });
  } catch {
    // Observers are best-effort evidence; assertions fall back to request logs.
  }
};

async function waitForJobsInteractive(page) {
  const startedAt = Date.now();
  await page.waitForFunction(() => {
    const state = document.body?.getAttribute("data-jobs-startup-state") || "loading";
    return state !== "loading";
  }, null, { timeout: BOOT_TIMEOUT_MS });
  return Date.now() - startedAt;
}

export function createRequestTracker(page) {
  const requests = [];
  let legLabel = "boot";
  let mainFrameNavigationPending = false;
  page.on("request", request => {
    if (request.isNavigationRequest() && request.frame() === page.mainFrame()) {
      mainFrameNavigationPending = true;
    }
    requests.push({
      url: request.url(),
      leg: legLabel,
      atMs: Date.now()
    });
  });
  // A cross-document commit replaces the document. In-flight requests from the
  // outgoing document are dropped with the whole recorded boot list, completed
  // entries included: without this reset the Admin boot waterfall
  // (/ops/dashboard-health among it) failed a check the Jobs page never
  // broke. No app code drops or reports them for the discarded document: the
  // container build never loads the desktop pagehide path (lifecycle-session.js
  // is rejected as unreachable). Only a commit that followed a main-frame
  // navigation request clears, and only the top frame's: the Jobs page's
  // first-render history.replaceState emits framenavigated and keeps the boot
  // requests, as does a subframe's navigation in this leg.
  page.on("framenavigated", frame => {
    if (!mainFrameNavigationPending || frame !== page.mainFrame()) return;
    mainFrameNavigationPending = false;
    requests.length = 0;
  });
  return {
    requests,
    setLeg(label) {
      legLabel = label;
    }
  };
}

function findForbidden(entries) {
  return FORBIDDEN_INITIAL.flatMap(({ label, re }) => (
    entries.filter(item => re.test(item.url)).map(item => ({ what: label, url: item.url }))
  ));
}

async function collectMetrics(page) {
  return page.evaluate(() => {
    const perf = window.__baluffoPerf || { longTasks: [], shifts: [], lcp: [] };
    const badge = document.querySelector('[data-ui="refresh-jobs-needed-badge"]');
    const notice = document.querySelector('[data-ui="guest-signin-notice"]');
    const guestCopy = document.querySelector('[data-ui="guest-signin-notice-guest"]');
    const profileCopy = document.querySelector('[data-ui="guest-signin-notice-profile"]');
    return {
      startupState: document.body?.getAttribute("data-jobs-startup-state") || "",
      sourceStatus: String(document.querySelector('[data-ui="source-status"]')?.textContent || ""),
      badgeVisible: Boolean(badge && !badge.classList.contains("hidden")),
      noticeVisible: Boolean(notice && !notice.hidden),
      guestCopyVisible: Boolean(guestCopy && !guestCopy.hidden),
      profileCopyVisible: Boolean(profileCopy && !profileCopy.hidden),
      clsTotal: Number(perf.shifts
        .filter(shift => !shift.hadRecentInput)
        .reduce((total, shift) => total + shift.value, 0)
        .toFixed(4)),
      shifts: perf.shifts,
      longTasks: [...perf.longTasks].sort((a, b) => b.duration - a.duration),
      lcp: perf.lcp.at(-1) || null,
      rowSampleCount: document.querySelectorAll("#jobs-list > *").length,
      perfMarks: performance.getEntriesByType("mark").map(entry => entry.name),
      perfMeasures: performance.getEntriesByType("measure").map(entry => ({
        name: entry.name,
        durationMs: Math.round(entry.duration)
      }))
    };
  });
}

const SEED_PAGE_PATH = "styles/base.css";

function trimBaseUrl(baseUrl) {
  return String(baseUrl || "").replace(/\/+$/, "");
}

export function resolveWarmSeedFeedUrl(baseUrl) {
  return new URL("data/jobs-unified-light.json", `${trimBaseUrl(baseUrl)}/`).href;
}

// Warm seeding needs the HTTP cache primed by a real boot *and* a moment where
// no Jobs code is running. A booted jobs.html writes the feed it fetched to the
// same cache entry before first interactive, so seeding on top of it lets that
// write land between the seed's put and its read-back -- the "persisted 24 of
// 5000 rows" failure. Prime one boot, then seed from a same-origin document
// that starts no app code.
export async function prepareWarmState(page, { baseUrl, seed = seedWarmState } = {}) {
  const origin = trimBaseUrl(baseUrl);
  await page.goto(`${origin}/jobs.html`, { waitUntil: "domcontentloaded" });
  await waitForJobsInteractive(page);
  await page.goto(`${origin}/${SEED_PAGE_PATH}`);
  return seed(page, { feedUrl: resolveWarmSeedFeedUrl(origin) });
}

export async function seedWarmState(page, {
  signalId = "perf-warm-signal-1",
  rowFloor = SEED_ROW_FLOOR,
  feedUrl = "data/jobs-unified-light.json",
  rows: suppliedRows = null
} = {}) {
  const cacheSource = readFileSync(
    new URL("../frontend/jobs/app/cache.js", import.meta.url),
    "utf8"
  );
  return page.evaluate(async ({
    signalId,
    rowFloor,
    feedUrl,
    suppliedRows,
    cacheSource,
    cacheSchema
  }) => {
    localStorage.removeItem("baluffo_jobs_auto_refresh_applied");
    localStorage.setItem("baluffo_jobs_auto_refresh_signal", JSON.stringify({
      id: signalId,
      source: "admin_fetcher",
      finishedAt: new Date().toISOString()
    }));

    let rows;
    if (Array.isArray(suppliedRows)) {
      rows = suppliedRows;
    } else {
      const response = await fetch(feedUrl);
      const payload = await response.json();
      rows = Array.isArray(payload) ? payload : Array.isArray(payload?.jobs) ? payload.jobs : [];
    }
    if (rows.length === 0) {
      // Without a floor guard the expansion below never terminates, turning a
      // missing fixture into a hung gate instead of a failed one.
      throw new Error(`No rows to seed the Jobs cache from ${feedUrl}.`);
    }
    if (rows.length < rowFloor) {
      const expanded = [];
      while (expanded.length < rowFloor) {
        for (const row of rows) {
          expanded.push({ ...row, id: `${row.id}-x${expanded.length}` });
        }
      }
      rows = expanded.slice(0, rowFloor);
    }

    // Use the app's own cache module so seeding, repair, and seen-row
    // preservation run the same path the Jobs page runs at boot.
    const moduleUrl = URL.createObjectURL(new Blob([cacheSource], { type: "text/javascript" }));
    try {
      const cache = await import(moduleUrl);
      const db = await cache.openJobsCacheDb({
        indexedDb: indexedDB,
        dbName: cacheSchema.dbName,
        dbVersion: cacheSchema.dbVersion,
        cacheStore: cacheSchema.cacheStore,
        seenStore: cacheSchema.seenStore
      });
      try {
        await cache.writeJobsCache(rows, {
          openDb: async () => db,
          cacheStore: cacheSchema.cacheStore,
          cacheKey: cacheSchema.cacheKey
        });
        const cached = await cache.readJobsCache({
          openDb: async () => db,
          cacheStore: cacheSchema.cacheStore,
          cacheKey: cacheSchema.cacheKey
        });
        const cachedRowCount = Array.isArray(cached?.jobs) ? cached.jobs.length : 0;
        if (cachedRowCount !== rows.length) {
          throw new Error(
            `Jobs cache persisted ${cachedRowCount} of ${rows.length} rows after seeding`
            + ` (savedAt=${Number(cached?.savedAt) || 0}); the entry changed after the seed wrote it.`
          );
        }
      } finally {
        db.close();
      }
    } finally {
      URL.revokeObjectURL(moduleUrl);
    }
    return rows.length;
  }, {
    signalId,
    rowFloor,
    feedUrl,
    suppliedRows,
    cacheSource,
    cacheSchema: {
      dbName: JOBS_CACHE_DB,
      dbVersion: JOBS_CACHE_DB_VERSION,
      cacheStore: JOBS_CACHE_STORE,
      seenStore: JOBS_SEEN_STORE,
      cacheKey: JOBS_CACHE_KEY
    }
  });
}

function reportChecks(checks) {
  let failed = 0;
  for (const check of checks) {
    const mark = check.ok ? "PASS" : "FAIL";
    console.log(`[${mark}] ${check.name}${check.detail ? ` -- ${check.detail}` : ""}`);
    if (!check.ok) failed += 1;
  }
  return failed;
}

async function runBootMode(browser, args) {
  const context = await browser.newContext();
  const page = await context.newPage();
  await page.addInitScript(PERF_INIT_SNIPPET);
  const consoleLog = [];
  page.on("console", message => {
    if (!["error", "warning"].includes(message.type())) return;
    consoleLog.push(`[console.${message.type()}] ${message.text()}`);
  });
  page.on("pageerror", error => consoleLog.push(`[pageerror] ${String(error?.stack || error?.message || error)}`));

  let seededRowCount = 0;
  if (args.mode === "warm") {
    seededRowCount = await prepareWarmState(page, { baseUrl: args.baseUrl });
    console.log(`[seed] IndexedDB cache rows: ${seededRowCount}; unapplied signal written`);
  }

  const tracker = createRequestTracker(page);
  await page.goto(`${args.baseUrl}/jobs.html`);
  const interactiveMs = await waitForJobsInteractive(page);
  const interactiveAtMs = Date.now();

  await page.waitForTimeout(BOOT_GRACE_MS);
  const metrics = await collectMetrics(page);

  // Acceptance contract: the full feed may be requested before interactive;
  // the report probe and Ops calls are the forbidden pre-interactive work.
  const preInteractiveRequests = tracker.requests.filter(item => item.atMs <= interactiveAtMs);
  const forbiddenInBoot = findForbidden(preInteractiveRequests);
  const forbiddenAfterBoot = findForbidden(tracker.requests.filter(item => item.atMs > interactiveAtMs));
  const lightFeedRequested = tracker.requests.some(item => LIGHT_FEED_RE.test(item.url));
  const preInteractiveLightFeed = preInteractiveRequests.some(item => LIGHT_FEED_RE.test(item.url));

  const checks = [
    { name: "no pre-interactive jobs-fetch-report.json request", ok: !forbiddenInBoot.some(item => item.what === "jobs-fetch-report.json") },
    { name: "no pre-interactive /ops/task-state request", ok: !forbiddenInBoot.some(item => item.what === "/ops/task-state") },
    { name: "no pre-interactive /ops/dashboard-health request", ok: !forbiddenInBoot.some(item => item.what === "/ops/dashboard-health") },
    { name: "full feed requested before interactive", ok: preInteractiveLightFeed, detail: preInteractiveLightFeed ? undefined : "not observed" },
    { name: "interactive under 5000ms", ok: interactiveMs < 5000, detail: `${interactiveMs}ms` },
    { name: "CLS below 0.1", ok: metrics.clsTotal < 0.1, detail: `cls=${metrics.clsTotal}` },
    { name: "no long task above 200ms during boot", ok: metrics.longTasks.every(task => task.duration <= 200), detail: `max=${metrics.longTasks[0]?.duration ?? 0}ms` },
    { name: "source status reflects bounded boot", ok: /startup snapshot|local cache|Use Reload|Syncing full feed|Unified JSON light/i.test(metrics.sourceStatus), detail: metrics.sourceStatus },
    { name: "guest notice stays present", ok: metrics.noticeVisible, detail: `guest=${metrics.guestCopyVisible} profile=${metrics.profileCopyVisible}` },
    { name: "exactly one notice copy visible", ok: metrics.guestCopyVisible !== metrics.profileCopyVisible }
  ];

  if (args.mode === "warm") {
    checks.push({ name: "boot did not render from cache", ok: !/local cache/i.test(metrics.sourceStatus), detail: metrics.sourceStatus });
    // The Reload button and Updates-found badge were removed with the density
    // pass — full-feed hydration is automatic. The boot check above covers the
    // warm signal's refresh because the full feed is now the first request.
  }

  const summary = {
    mode: args.mode,
    baseUrl: args.baseUrl,
    capturedAt: new Date().toISOString(),
    seededRowCount,
    interactiveMs,
    lightFeedRequested,
    preInteractiveLightFeed,
    preInteractiveRequests: preInteractiveRequests.map(item => item.url.replace(args.baseUrl, "")),
    forbiddenInBoot,
    forbiddenAfterBootInformational: forbiddenAfterBoot,
    consoleLog,
    ...metrics
  };

  mkdirSync(args.outDir, { recursive: true });
  const summaryPath = path.join(args.outDir, `container-jobs-${args.mode}-${Date.now()}.json`);
  writeFileSync(summaryPath, `${JSON.stringify(summary, null, 2)}\n`, "utf8");
  console.log(`[summary] ${summaryPath}`);
  console.log(`[metrics] interactiveMs=${interactiveMs} cls=${metrics.clsTotal} maxLongTask=${metrics.longTasks[0]?.duration ?? 0}ms rowsRendered=${metrics.rowSampleCount} status="${metrics.sourceStatus}"`);

  await context.close();
  return reportChecks(checks);
}

async function runNavMode(browser, args) {
  const context = await browser.newContext();
  const page = await context.newPage();
  await page.addInitScript(PERF_INIT_SNIPPET);
  const tracker = createRequestTracker(page);

  await page.goto(`${args.baseUrl}/admin.html`, { waitUntil: "domcontentloaded" });
  await page.waitForSelector("#admin-content", { timeout: 60_000 });

  const legs = [];
  let failed = 0;
  for (const [index, leg] of ["admin-to-jobs", "jobs-to-admin-and-back"].entries()) {
    tracker.setLeg(`leg${index + 1}-${leg}`);
    const legStart = Date.now();
    await page.goto(`${args.baseUrl}/jobs.html`);
    const interactiveMs = await waitForJobsInteractive(page);
    const legInteractiveAtMs = Date.now();
    await page.waitForTimeout(BOOT_GRACE_MS);
    const metrics = await collectMetrics(page);
    const legRequests = tracker.requests.filter(item => item.leg === `leg${index + 1}-${leg}`
      && item.atMs >= legStart && item.atMs <= legInteractiveAtMs);
    const forbiddenInBoot = findForbidden(legRequests);
    const check = {
      leg,
      interactiveMs,
      forbiddenInBoot,
      clsTotal: metrics.clsTotal,
      maxLongTask: metrics.longTasks[0]?.duration ?? 0
    };
    legs.push(check);
    failed += reportChecks([
      { name: `${leg}: no forbidden initial requests`, ok: forbiddenInBoot.length === 0, detail: forbiddenInBoot.map(item => item.what).join(",") || "none" },
      { name: `${leg}: interactive under 5000ms`, ok: interactiveMs < 5000, detail: `${interactiveMs}ms` },
      { name: `${leg}: no long task above 200ms`, ok: check.maxLongTask <= 200, detail: `max=${check.maxLongTask}ms` }
    ]);
    if (index === 0) {
      await page.goto(`${args.baseUrl}/admin.html`, { waitUntil: "domcontentloaded" });
      await page.waitForSelector("#admin-content", { timeout: 60_000 });
    }
  }

  mkdirSync(args.outDir, { recursive: true });
  const summaryPath = path.join(args.outDir, `container-jobs-nav-${Date.now()}.json`);
  writeFileSync(summaryPath, `${JSON.stringify({ mode: "nav", baseUrl: args.baseUrl, capturedAt: new Date().toISOString(), legs }, null, 2)}\n`, "utf8");
  console.log(`[summary] ${summaryPath}`);

  await context.close();
  return failed;
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  console.log(`[measure] mode=${args.mode} base=${args.baseUrl}`);
  const browser = await chromium.launch();
  try {
    const failures = args.mode === "nav"
      ? await runNavMode(browser, args)
      : await runBootMode(browser, args);
    console.log(failures === 0 ? "[result] ALL CHECKS PASSED" : `[result] ${failures} CHECK(S) FAILED`);
    process.exitCode = failures === 0 ? 0 : 1;
  } finally {
    await browser.close();
  }
}

// Imported by the warm-seeder regression test; only a direct run measures.
const invokedDirectly = Boolean(process.argv[1])
  && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (invokedDirectly) {
  main().catch(error => {
    console.error(error);
    process.exit(1);
  });
}
