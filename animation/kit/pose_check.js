#!/usr/bin/env node
/*
 * Post-action pose check.
 *
 *   node pose_check.js <work/index.html> [--at 0.9] [--tol 0.75] [--json]
 *
 * A beat is only correct if the pose the action built is still there when the
 * beat ends. This seeks to `--at` (fraction of the timeline), then compares
 * every animated property against what the timeline says it should be.
 *
 * The expectation is not "the action's peak", because two things make that
 * wrong:
 *
 *   returning gestures  a nod or a shake is a yoyo tween with an even number
 *                       of cycles, so at the end it is back at its start value
 *   later overrides     a second walk step legitimately re-tweens the same
 *                       thigh, and the last tween that starts before the sample
 *                       is the one that owns the property
 *
 * A tween that is still running at the sample is reported as in flight and not
 * judged. That leaves the drift class of bug (a scene-long tween fighting an
 * action) as a hard failure: the action starts later, so it owns the property,
 * and the drifting value shows up as a mismatch.
 */
const path = require("path");

const PW = path.join(__dirname, "node_modules", "playwright");
const {chromium} = require(PW);

const SKIP = new Set(["duration", "ease", "delay", "repeat", "repeatDelay", "yoyo", "stagger",
  "onUpdate", "onComplete", "onStart", "onRepeat", "paused", "immediateRender", "overwrite",
  "transformOrigin", "svgOrigin", "smoothOrigin", "data", "id", "callbackScope", "lazy"]);

const args = process.argv.slice(2);
const file = args.find((a) => !a.startsWith("--"));
if (!file) {
  console.error("usage: node pose_check.js <work/index.html> [--at 0.9] [--tol 0.75] [--json]");
  process.exit(2);
}
const flag = (name, fallback) => {
  const i = args.indexOf(`--${name}`);
  return i === -1 ? fallback : Number(args[i + 1]);
};
const at = flag("at", 0.9);
const tol = flag("tol", 0.75);
const asJson = args.includes("--json");

(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({viewport: {width: 1080, height: 1920}});
  await page.goto(`file://${path.resolve(file)}`);
  await page.waitForFunction("window.__sceneReady");

  const report = await page.evaluate(({at, skip}) => {
    const SKIPPED = new Set(skip);
    const tl = window.__timelines.main;
    const gsap = window.gsap;
    const duration = tl.duration();
    const sample = at * duration;

    // Playback renders every frame, so a jump straight to the sample can leave a
    // stale value from a tween that already finished. Step forward instead.
    const seek = (seconds) => {
      const target = Math.max(0, Math.min(duration, seconds));
      tl.progress(0, true);
      for (let t = 0; t < target; t += 1 / 60) tl.progress(t / duration, true);
      tl.progress(target / duration, true);
    };

    const labels = new Map();
    for (const actor of window.__scene2d.actors) {
      labels.set(actor.g, `${actor.id}.root`);
      for (const [name, node] of Object.entries(actor.joints)) {
        const key = `${actor.id}.${name}`;
        labels.set(node, key);
        if (node.__jointState) labels.set(node.__jointState, key);
      }
    }
    for (const prop of window.__scene2d.props) {
      if (prop.g) labels.set(prop.g, prop.id);
      if (prop.panel) labels.set(prop.panel, `${prop.id}.panel`);
    }
    const label = (node) => labels.get(node) || node.getAttribute?.("id") || node.tagName || "?";

    const tweens = tl.getChildren(false, true, false).map((t) => ({
      targets: t.targets(),
      start: t.startTime(),
      end: t.startTime() + t.totalDuration(),
      repeat: t.repeat(),
      yoyo: !!t.vars.yoyo,
      vars: Object.fromEntries(Object.entries(t.vars).filter(
        ([k, v]) => !SKIPPED.has(k) && typeof v === "number")),
    })).filter((t) => Object.keys(t.vars).length);

    // property -> the last tween that starts before the sample
    const owners = new Map();
    for (const t of tweens) {
      if (t.start > sample) continue;
      for (const node of t.targets) {
        for (const prop of Object.keys(t.vars)) {
          const key = `${label(node)}\u0000${prop}`;
          const held = owners.get(key);
          if (!held || t.start >= held.start) owners.set(key, {...t, node, prop});
        }
      }
    }

    const rows = [];
    for (const [key, owner] of owners) {
      const [name, prop] = key.split("\u0000");
      if (!labels.has(owner.node)) continue;          // overlay text, not a pose
      if (owner.end > sample) {                       // still animating: nothing to hold
        rows.push({name, prop, expected: null, actual: null, delta: null, note: "in flight"});
        continue;
      }
      // a yoyo tween with an even number of cycles ends where it started
      const cycles = owner.repeat + 1;
      const returns = owner.yoyo && cycles % 2 === 0;
      let expected;
      if (returns) {
        seek(owner.start - 0.002);
        expected = Number(gsap.getProperty(owner.node, prop));
      } else {
        expected = owner.vars[prop];
      }
      rows.push({name, prop, expected: Number(expected), actual: null, delta: null,
        note: returns ? "returns" : "", node: owner.node});
    }

    seek(sample);
    for (const row of rows) {
      if (row.expected === null) continue;
      row.actual = Number(gsap.getProperty(row.node, row.prop));
      row.delta = Math.round((row.actual - row.expected) * 100) / 100;
      delete row.node;
    }
    for (const row of rows) delete row.node;
    return {duration, sample, rows: rows.sort((a, b) => a.name.localeCompare(b.name))};
  }, {at, skip: [...SKIP]});

  await browser.close();

  const bad = report.rows.filter((r) => r.delta !== null && Math.abs(r.delta) > tol);
  if (asJson) {
    console.log(JSON.stringify({...report, tol, bad: bad.length}, null, 2));
  } else {
    console.log(`timeline ${report.duration.toFixed(2)}s, sample ${report.sample.toFixed(2)}s, tol ${tol}`);
    for (const r of report.rows) {
      const value = r.actual === null ? r.note
        : `${r.expected} -> ${r.actual} (${r.delta > 0 ? "+" : ""}${r.delta})`;
      const mark = r.delta !== null && Math.abs(r.delta) > tol ? "FAIL" : "ok  ";
      console.log(`  ${mark} ${r.name.padEnd(14)} ${r.prop.padEnd(9)} ${value}`);
    }
    console.log(bad.length ? `\n${bad.length} joint(s) did not hold` : "\nall joints hold");
  }
  process.exit(bad.length ? 1 : 0);
})();
