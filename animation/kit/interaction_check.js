#!/usr/bin/env node
"use strict";
const path = require("path");
const {pathToFileURL} = require("url");
const {chromium} = require(path.join(__dirname, "node_modules", "playwright"));

async function main() {
  const file = process.argv[2];
  if (!file) throw new Error("usage: node interaction_check.js <rendered-scene-index.html>");
  const browser = await chromium.launch({headless: true});
  try {
    const page = await browser.newPage({viewport: {width: 1080, height: 1920}});
    const errors = [];
    page.on("pageerror", (error) => errors.push(String(error)));
    await page.goto(pathToFileURL(path.resolve(file)).href);
    await page.waitForFunction(() => window.__sceneReady === true, {timeout: 15000});
    const result = await page.evaluate(() => {
      const timeline = window.__timelines?.main;
      const scene = window.__scene2d;
      const physics = window.LoveItInteractionPhysics;
      if (!timeline || !scene || !physics) throw new Error("scene, timeline, or interaction physics module unavailable");
      const duration = timeline.duration();
      timeline.time(0, false);
      for (let t = 1 / 60; t < duration; t += 1 / 60) timeline.time(t, false);
      timeline.time(duration, false);
      const interactions = (scene.interactions || []).map((entry) => {
        const end = entry.lastBounds || entry.startBounds || {};
        const start = entry.startBounds || {};
        const metrics = {
          targetId: entry.targetId,
          contactRatio: entry.samples ? entry.contactSamples / entry.samples : 0,
          objectTravelPx: Math.hypot((end.centerX || 0) - (start.centerX || 0), (end.centerY || 0) - (start.centerY || 0)),
          objectVerticalTravelPx: Math.abs((end.centerY || 0) - (start.centerY || 0)),
          actorTravelPx: Math.hypot((entry.lastActorX || entry.startActorX || 0) - (entry.startActorX || 0),
            (entry.lastActorY || entry.startActorY || 0) - (entry.startActorY || 0)),
          footDriftPx: Number(entry.maxFootDriftPx) || 0,
          samples: entry.samples || 0,
        };
        return {action: entry.action, targetId: entry.targetId, metrics, ...physics.evaluateInteraction(entry.action, metrics)};
      });
      const failed = interactions.find((entry) => !entry.ok);
      const sceneError = scene.sceneError || null;
      return {
        ok: !failed && !sceneError,
        failureLayer: failed ? failed.failureLayer : (sceneError ? "renderer" : "none"),
        failedInteraction: failed || null, interactions, sceneError, duration,
        reason: sceneError || (failed ? failed.reason : ""),
      };
    });
    result.pageErrors = errors;
    if (errors.length && result.ok) {
      result.ok = false; result.failureLayer = "renderer";
      result.reason = "browser runtime error: " + errors.join("; ").slice(0, 800);
    }
    process.stdout.write(JSON.stringify(result) + "\n");
    if (!result.ok) process.exitCode = 1;
  } finally { await browser.close(); }
}
main().catch((error) => { process.stderr.write(String(error.stack || error) + "\n"); process.exitCode = 2; });
