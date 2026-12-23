#!/usr/bin/env node
/**
 * Render the Remotion canvas from a Python-emitted timeline.
 *
 *   npm run render -- --json ../timeline.json --out ../short-remotion.mp4
 *
 * Remotion's staticFile() only serves files under remotion/public, so every
 * asset the timeline names is staged there and the paths are rewritten. This
 * keeps the timeline portable: absolute paths, repo-relative paths and clips/
 * all work the same.
 */
import fs from "node:fs";
import path from "node:path";
import {spawnSync} from "node:child_process";
import {fileURLToPath} from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const remotionDir = path.resolve(here, "..");
const repoRoot = path.resolve(remotionDir, "..");
const publicDir = path.join(remotionDir, "public");

function arg(name, fallback) {
  const i = process.argv.indexOf(name);
  return i >= 0 && process.argv[i + 1] ? process.argv[i + 1] : fallback;
}

function resolveFile(p) {
  if (!p) return null;
  const candidates = path.isAbsolute(p)
    ? [p]
    : [path.resolve(process.cwd(), p), path.resolve(remotionDir, p), path.resolve(repoRoot, p)];
  return candidates.find((c) => fs.existsSync(c)) || null;
}

function stage(src, sub) {
  const found = resolveFile(src);
  if (!found) {
    throw new Error(`timeline asset not found: ${src}`);
  }
  const destDir = path.join(publicDir, sub);
  fs.mkdirSync(destDir, {recursive: true});
  const dest = path.join(destDir, path.basename(found));
  const srcStat = fs.statSync(found);
  if (!fs.existsSync(dest) || fs.statSync(dest).size !== srcStat.size) {
    fs.copyFileSync(found, dest);
  }
  return `${sub}/${path.basename(found)}`;
}

const jsonArg = arg("--json", "../timeline.json");
const outArg = arg("--out", "../short-remotion.mp4");
const jsonPath = resolveFile(jsonArg);
if (!jsonPath) throw new Error(`timeline not found: ${jsonArg}`);
const outPath = path.isAbsolute(outArg) ? outArg : path.resolve(process.cwd(), outArg);

const timeline = JSON.parse(fs.readFileSync(jsonPath, "utf8"));

// Bundle the fonts the repo vendors; never rely on a system handwriting font.
const fontDir = path.join(repoRoot, "fonts");
if (fs.existsSync(fontDir)) {
  for (const name of fs.readdirSync(fontDir)) {
    if (/\.(ttf|otf|woff2)$/i.test(name)) stage(path.join(fontDir, name), "fonts");
  }
}
for (const spec of [timeline.fonts.headline_sans, timeline.fonts.headline_hand, timeline.fonts.caption]) {
  spec.src = stage(spec.src, "fonts");
}

timeline.audio.voice = stage(timeline.audio.voice, "media");
if (timeline.audio.music && timeline.audio.music.src) {
  timeline.audio.music.src = stage(timeline.audio.music.src, "media");
}
for (const seg of timeline.segments) {
  if (seg.type === "talking_head") seg.clip = stage(seg.clip, "media");
  if (seg.type === "graphic_takeover" && seg.pip) seg.pip.clip = stage(seg.pip.clip, "media");
}

const stagedJson = path.join(publicDir, "timeline.json");
fs.mkdirSync(publicDir, {recursive: true});
fs.writeFileSync(stagedJson, JSON.stringify(timeline, null, 1));
const propsPath = path.join(publicDir, "props.json");
fs.writeFileSync(propsPath, JSON.stringify({timeline}, null, 1));

const npx = process.platform === "win32" ? "npx.cmd" : "npx";
const extra = process.argv.slice(2).filter((a) => a !== "--json" && a !== jsonArg && a !== "--out" && a !== outArg);
const cmd = [
  npx,
  "remotion",
  "render",
  "src/index.ts",
  "Short",
  outPath,
  `--props=${propsPath}`,
  "--codec=h264",
  "--overwrite",
  ...extra,
];
console.log("+", cmd.join(" "));
const res = spawnSync(cmd[0], cmd.slice(1), {stdio: "inherit", cwd: remotionDir});
process.exit(res.status ?? 1);
