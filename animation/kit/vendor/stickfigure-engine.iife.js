/*
 * Browser IIFE adaptation of StickFigure-Animation-Engine v1.0.0.
 * Upstream: https://github.com/GmasterPo/StickFigure-Animation-Engine
 * Source: dist/stickfigure-engine.mjs (commit b8833fbe17aa5542daae141b88b3337a0bc4fa00)
 * Only the final ESM export list is attached to window.StickFigureEngine;
 * the bundled engine implementation is otherwise unchanged.
 */
(function (global) {
"use strict";
/*!
 * StickFigure-Animation-Engine v1.0.0
 * MIT License - https://github.com/GmasterPo/StickFigure-Animation-Engine
 * Generated bundle of src/*.js. Edit the source modules and run `npm run build`.
 * Skeleton: stick-humanoid | Formats: stickfigure-clip, stickfigure-manifest, stickfigure-atlas
 */

// ---- src/emitter.js --------------------------------------------------
// SPDX-License-Identifier: MIT
// Minimal event emitter shared by the mixer, state machine and sprite player.

class Emitter {
  constructor() {
    this._listeners = new Map();
  }

  on(name, fn) {
    if (!this._listeners.has(name)) this._listeners.set(name, new Set());
    this._listeners.get(name).add(fn);
    return () => this.off(name, fn);
  }

  once(name, fn) {
    const off = this.on(name, (payload) => {
      off();
      fn(payload);
    });
    return off;
  }

  off(name, fn) {
    const set = this._listeners.get(name);
    if (set) {
      set.delete(fn);
      if (!set.size) this._listeners.delete(name);
    }
  }

  emit(name, payload) {
    const set = this._listeners.get(name);
    if (set) for (const fn of [...set]) fn(payload);
    const any = this._listeners.get('*');
    if (any) for (const fn of [...any]) fn({ type: name, payload });
    return this;
  }

  removeAllListeners(name) {
    if (name) this._listeners.delete(name);
    else this._listeners.clear();
    return this;
  }
}

// ---- src/math.js -----------------------------------------------------
// SPDX-License-Identifier: MIT
// Small, dependency-free math helpers shared by every StickFigure repository.

const DEG2RAD = Math.PI / 180;
const RAD2DEG = 180 / Math.PI;
const TAU = Math.PI * 2;

function clamp(v, min = 0, max = 1) {
  return v < min ? min : v > max ? max : v;
}

function lerp(a, b, t) {
  return a + (b - a) * t;
}

function invLerp(a, b, v) {
  return a === b ? 0 : (v - a) / (b - a);
}

function mod(n, m) {
  return ((n % m) + m) % m;
}

/** Frame-rate independent exponential smoothing. */
function damp(current, target, lambda, dt) {
  return lerp(current, target, 1 - Math.exp(-lambda * dt));
}

/** Wrap an angle in degrees to the (-180, 180] range. */
function wrapDeg(a) {
  return mod(a + 180, 360) - 180;
}

/** Interpolate angles in degrees along the shortest arc. */
function lerpAngle(a, b, t) {
  return a + wrapDeg(b - a) * t;
}

function smoothstep(t) {
  t = clamp(t);
  return t * t * (3 - 2 * t);
}

function catmullRom(p0, p1, p2, p3, t) {
  const t2 = t * t;
  const t3 = t2 * t;
  return 0.5 * (
    2 * p1 +
    (-p0 + p2) * t +
    (2 * p0 - 5 * p1 + 4 * p2 - p3) * t2 +
    (-p0 + 3 * p1 - 3 * p2 + p3) * t3
  );
}

/**
 * Named easing curves. Every animation keyframe may reference one of these
 * names as its outgoing segment easing; the engine falls back to the clip's
 * default easing when a keyframe does not specify one.
 */
const EASINGS = {
  linear: (t) => t,
  hold: () => 0,
  step: (t) => (t < 1 ? 0 : 1),
  easeInSine: (t) => 1 - Math.cos((t * Math.PI) / 2),
  easeOutSine: (t) => Math.sin((t * Math.PI) / 2),
  easeInOutSine: (t) => -(Math.cos(Math.PI * t) - 1) / 2,
  easeInQuad: (t) => t * t,
  easeOutQuad: (t) => 1 - (1 - t) * (1 - t),
  easeInOutQuad: (t) => (t < 0.5 ? 2 * t * t : 1 - Math.pow(-2 * t + 2, 2) / 2),
  easeInCubic: (t) => t * t * t,
  easeOutCubic: (t) => 1 - Math.pow(1 - t, 3),
  easeInOutCubic: (t) => (t < 0.5 ? 4 * t * t * t : 1 - Math.pow(-2 * t + 2, 3) / 2),
  easeInQuart: (t) => Math.pow(t, 4),
  easeOutQuart: (t) => 1 - Math.pow(1 - t, 4),
  easeInExpo: (t) => (t === 0 ? 0 : Math.pow(2, 10 * t - 10)),
  easeOutExpo: (t) => (t === 1 ? 1 : 1 - Math.pow(2, -10 * t)),
  easeInOutExpo: (t) =>
    t === 0 ? 0 : t === 1 ? 1 : t < 0.5 ? Math.pow(2, 20 * t - 10) / 2 : (2 - Math.pow(2, -20 * t + 10)) / 2,
  easeOutBack: (t) => 1 + 2.70158 * Math.pow(t - 1, 3) + 1.70158 * Math.pow(t - 1, 2),
  easeInOutBack: (t) =>
    t < 0.5
      ? (Math.pow(2 * t, 2) * (3.5949095 * 2 * t - 2.5949095)) / 2
      : (Math.pow(2 * t - 2, 2) * (3.5949095 * (2 * t - 2) + 2.5949095) + 2) / 2,
  easeOutElastic: (t) => {
    if (t === 0 || t === 1) return t;
    return Math.pow(2, -10 * t) * Math.sin((t * 10 - 0.75) * ((2 * Math.PI) / 3)) + 1;
  },
  easeOutBounce: (t) => {
    const n1 = 7.5625;
    const d1 = 2.75;
    if (t < 1 / d1) return n1 * t * t;
    if (t < 2 / d1) return n1 * (t -= 1.5 / d1) * t + 0.75;
    if (t < 2.5 / d1) return n1 * (t -= 2.25 / d1) * t + 0.9375;
    return n1 * (t -= 2.625 / d1) * t + 0.984375;
  },
};

function ease(name, t) {
  if (typeof name === 'function') return name(clamp(t));
  const fn = EASINGS[name];
  return (fn || EASINGS.easeInOutSine)(clamp(t));
}

/** Tiny 2D vector helpers. Vectors are plain `{x, y}` objects. */
const V = {
  add: (a, b) => ({ x: a.x + b.x, y: a.y + b.y }),
  sub: (a, b) => ({ x: a.x - b.x, y: a.y - b.y }),
  mul: (a, s) => ({ x: a.x * s, y: a.y * s }),
  len: (a) => Math.hypot(a.x, a.y),
  dist: (a, b) => Math.hypot(a.x - b.x, a.y - b.y),
  norm: (a) => {
    const l = Math.hypot(a.x, a.y) || 1;
    return { x: a.x / l, y: a.y / l };
  },
  dot: (a, b) => a.x * b.x + a.y * b.y,
  perp: (a) => ({ x: -a.y, y: a.x }),
  rotate: (a, deg) => {
    const r = deg * DEG2RAD;
    const c = Math.cos(r);
    const s = Math.sin(r);
    return { x: a.x * c - a.y * s, y: a.x * s + a.y * c };
  },
  fromAngle: (deg, length = 1) => ({
    x: Math.cos(deg * DEG2RAD) * length,
    y: Math.sin(deg * DEG2RAD) * length,
  }),
  lerp: (a, b, t) => ({ x: lerp(a.x, b.x, t), y: lerp(a.y, b.y, t) }),
};

function degToRad(deg) {
  return deg * DEG2RAD;
}

function radToDeg(rad) {
  return rad * RAD2DEG;
}

// ---- src/skeleton.js -------------------------------------------------
// SPDX-License-Identifier: MIT
// Bone hierarchy + forward kinematics for the default stick humanoid.
//
// Angle convention: 0deg points right (+X), 90deg points down (+Y, canvas
// coordinates are y-down). Every bone stores a *rest* angle relative to its
// parent; animation data stores a delta on top of that rest angle. This keeps
// animation JSON readable ("raise the upper arm by -90" reads like the motion)
// and lets any clip animate only the bones it cares about.

/**
 * The canonical rig. All four repositories use exactly this skeleton, so a clip
 * authored for one repository can be played by any of them.
 *
 * `depth: 'far'` limbs are rendered behind the torso with reduced opacity,
 * which is what gives a flat stick figure its sense of depth.
 */
const HUMANOID_SKELETON = {
  name: 'stick-humanoid',
  version: 1,
  units: 'px',
  // Standing height in px, hip at y=0, ground at y=+height/2. Informational.
  height: 112,
  bones: [
    { name: 'root', parent: null, length: 0, rest: 0, width: 0, kind: 'root' },
    { name: 'pelvis', parent: 'root', length: 6, rest: -90, width: 10 },
    { name: 'spine', parent: 'pelvis', length: 22, rest: 0, width: 10 },
    { name: 'chest', parent: 'spine', length: 18, rest: 0, width: 11 },
    { name: 'neck', parent: 'chest', length: 5, rest: 0, width: 7 },
    { name: 'head', parent: 'neck', length: 12, rest: 0, width: 0, radius: 8.5 },

    { name: 'upperArm.L', parent: 'chest', length: 17, rest: 180, offset: [13, -1.5], width: 6, depth: 'far' },
    { name: 'foreArm.L', parent: 'upperArm.L', length: 15, rest: 0, width: 5.5, depth: 'far' },
    { name: 'hand.L', parent: 'foreArm.L', length: 5, rest: 0, width: 4.5, depth: 'far' },

    { name: 'upperArm.R', parent: 'chest', length: 17, rest: 180, offset: [13, 1.5], width: 6, depth: 'near' },
    { name: 'foreArm.R', parent: 'upperArm.R', length: 15, rest: 0, width: 5.5, depth: 'near' },
    { name: 'hand.R', parent: 'foreArm.R', length: 5, rest: 0, width: 4.5, depth: 'near' },

    { name: 'thigh.L', parent: 'root', length: 20, rest: 90, width: 8.5, depth: 'far' },
    { name: 'shin.L', parent: 'thigh.L', length: 20, rest: 0, width: 7.5, depth: 'far' },
    { name: 'foot.L', parent: 'shin.L', length: 9, rest: -90, width: 5.5, depth: 'far' },

    { name: 'thigh.R', parent: 'root', length: 20, rest: 90, width: 8.5, depth: 'near' },
    { name: 'shin.R', parent: 'thigh.R', length: 20, rest: 0, width: 7.5, depth: 'near' },
    { name: 'foot.R', parent: 'shin.R', length: 9, rest: -90, width: 5.5, depth: 'near' },
  ],
  // Back-to-front painting order. Far limbs first, then the torso, then the
  // near limbs so the body reads clearly at small sizes.
  drawOrder: [
    'thigh.L', 'shin.L', 'foot.L',
    'upperArm.L', 'foreArm.L', 'hand.L',
    'pelvis', 'spine', 'chest', 'neck', 'head',
    'thigh.R', 'shin.R', 'foot.R',
    'upperArm.R', 'foreArm.R', 'hand.R',
  ],
};

/**
 * Neutral standing pose deltas, in degrees. Clips are authored on top of this
 * so a clip only has to describe what is unusual about it; unspecified bones
 * always fall back to this relaxed stance rather than a stiff T-pose.
 */
const BASIC_POSE = {
  'pelvis': 0,
  'spine': 2,
  'chest': -1,
  'neck': 1,
  'head': 0,
  'upperArm.L': -9,
  'foreArm.L': -12,
  'hand.L': 4,
  'upperArm.R': 7,
  'foreArm.R': -16,
  'hand.R': -3,
  'thigh.L': -4,
  'shin.L': 7,
  'foot.L': -3,
  'thigh.R': 3,
  'shin.R': 4,
  'foot.R': -1,
};

/** Create an empty pose object (root at the origin, all bones at rest). */
function createPose(root = { x: 0, y: 0, rot: 0 }) {
  return {
    root: { x: root.x || 0, y: root.y || 0, rot: root.rot || 0 },
    rotations: {},
  };
}

/** A pose holding the neutral stance. */
function restPose() {
  return { root: { x: 0, y: 0, rot: 0 }, rotations: { ...BASIC_POSE } };
}

class Skeleton {
  constructor(def = HUMANOID_SKELETON) {
    this.def = def;
    this.name = def.name;
    this.height = def.height;
    this.bones = def.bones.map((b, index) => ({
      index,
      name: b.name,
      parent: b.parent,
      parentIndex: def.bones.findIndex((p) => p.name === b.parent),
      length: b.length || 0,
      rest: b.rest || 0,
      offset: b.offset || null,
      width: b.width || 6,
      radius: b.radius || 0,
      depth: b.depth || (b.name.endsWith('.L') ? 'far' : b.name.endsWith('.R') ? 'near' : 'body'),
      kind: b.kind || 'bone',
    }));
    this.byName = new Map(this.bones.map((b) => [b.name, b]));
    this.names = this.bones.map((b) => b.name);
    this.drawOrder = (def.drawOrder || this.names).slice();
    this.basePose = { ...BASIC_POSE };
  }

  /** Every pose channel is optional; anything missing falls back to rest. */
  normalizePose(pose = {}) {
    const rotations = {};
    for (const bone of this.bones) {
      const delta = pose.rotations ? pose.rotations[bone.name] : undefined;
      rotations[bone.name] = Number.isFinite(delta) ? delta : bone.rest !== 0 ? 0 : 0;
    }
    const root = pose.root || {};
    return {
      root: {
        x: Number.isFinite(root.x) ? root.x : 0,
        y: Number.isFinite(root.y) ? root.y : 0,
        rot: Number.isFinite(root.rot) ? root.rot : 0,
      },
      rotations,
    };
  }

  /**
   * Forward kinematics. Returns world-space bone segments:
   * `{ bones: { name: { start, end, angle, width, radius, depth } }, order }`.
   */
  resolve(pose = restPose()) {
    const bones = {};
    const order = [];
    const rotations = pose.rotations || {};

    for (const bone of this.bones) {
      const delta = Number.isFinite(rotations[bone.name]) ? rotations[bone.name] : 0;
      const parent = bone.parentIndex >= 0 ? bones[bone.parent] : null;
      let startX, startY, parentAngle;

      if (parent) {
        const along = bone.offset ? bone.offset[0] : this.byName.get(bone.parent).length;
        const side = bone.offset ? bone.offset[1] || 0 : 0;
        const rad = parent.angle * DEG2RAD;
        const dx = Math.cos(rad);
        const dy = Math.sin(rad);
        startX = parent.start.x + dx * along - dy * side;
        startY = parent.start.y + dy * along + dx * side;
        parentAngle = parent.angle;
      } else {
        startX = pose.root ? pose.root.x : 0;
        startY = pose.root ? pose.root.y : 0;
        parentAngle = 0;
      }

      const angle = bone.kind === 'root' ? (pose.root ? pose.root.rot || 0 : 0) : parentAngle + bone.rest + delta;
      const rad = angle * DEG2RAD;
      const end = { x: startX + Math.cos(rad) * bone.length, y: startY + Math.sin(rad) * bone.length };

      bones[bone.name] = {
        name: bone.name,
        start: { x: startX, y: startY },
        end,
        angle,
        length: bone.length,
        width: bone.width,
        radius: bone.radius,
        depth: bone.depth,
        kind: bone.kind,
      };
      order.push(bone.name);
    }

    return { bones, order, root: pose.root || { x: 0, y: 0, rot: 0 } };
  }

  /** World position at `t` (0..1) along a bone. */
  pointOn(name, t = 1, pose = restPose()) {
    const { bones } = this.resolve(pose);
    const b = bones[name];
    if (!b) throw new Error(`Unknown bone "${name}"`);
    return { x: b.start.x + (b.end.x - b.start.x) * t, y: b.start.y + (b.end.y - b.start.y) * t };
  }

  /** World-space head centre (or any bone end) for camera/collision work. */
  joint(name, pose = restPose()) {
    const { bones } = this.resolve(pose);
    const b = bones[name];
    if (!b) throw new Error(`Unknown bone "${name}"`);
    return { ...b.end };
  }

  /** Axis-aligned bounds of a resolved pose, useful for camera framing. */
  bounds(pose = restPose()) {
    const { bones } = this.resolve(pose);
    let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
    for (const name of Object.keys(bones)) {
      const b = bones[name];
      for (const p of [b.start, b.end]) {
        minX = Math.min(minX, p.x);
        minY = Math.min(minY, p.y);
        maxX = Math.max(maxX, p.x);
        maxY = Math.max(maxY, p.y);
      }
      const r = b.radius || 0;
      if (r) {
        minX = Math.min(minX, b.end.x - r);
        minY = Math.min(minY, b.end.y - r);
        maxX = Math.max(maxX, b.end.x + r);
        maxY = Math.max(maxY, b.end.y + r);
      }
    }
    return { minX, minY, maxX, maxY, width: maxX - minX, height: maxY - minY };
  }

  /** Convert a pose authored for "facing right" into a mirrored facing. */
  mirrorPose(pose, facing = -1) {
    if (facing >= 0) return { root: { ...pose.root }, rotations: { ...pose.rotations } };
    return {
      root: { x: pose.root.x, y: pose.root.y, rot: 180 - (pose.root.rot || 0) },
      rotations: { ...pose.rotations },
    };
  }
}

const defaultSkeleton = new Skeleton();
const createSkeleton = (def) => new Skeleton(def);

// ---- src/clip.js -----------------------------------------------------
// SPDX-License-Identifier: MIT
// AnimationClip: sparse, eased keyframes over the stick humanoid rig, plus
// JSON serialisation. Clips are the portable unit of this ecosystem: every
// repository ships clips in this format and any engine instance can play them.

const CLIP_FORMAT = 'stickfigure-clip';
const CLIP_VERSION = '1.0';
const DEFAULT_EASE = 'easeInOutSine';
const LOOP_MODES = ['loop', 'once', 'pingpong'];

/**
 * A track is `[[time, value], [time, value, easing], ...]`.
 * `time` is in seconds, `value` is degrees for rotations / px for root offsets,
 * and `easing` names the curve used from that key to the next one.
 */
function normalizeKeys(keys = []) {
  return keys
    .map((k) => (Array.isArray(k) ? { t: Number(k[0]), v: Number(k[1]), ease: k[2] } : { t: Number(k.time), v: Number(k.value), ease: k.ease }))
    .filter((k) => Number.isFinite(k.t) && Number.isFinite(k.v))
    .sort((a, b) => a.t - b.t);
}

function sampleKeys(keys, time, defaultEase = DEFAULT_EASE) {
  if (!keys || keys.length === 0) return 0;
  if (keys.length === 1) return keys[0].v;
  if (time <= keys[0].t) return keys[0].v;
  const last = keys[keys.length - 1];
  if (time >= last.t) return last.v;

  let lo = 0;
  let hi = keys.length - 1;
  while (lo + 1 < hi) {
    const mid = (lo + hi) >> 1;
    if (keys[mid].t <= time) lo = mid;
    else hi = mid;
  }
  const a = keys[lo];
  const b = keys[hi];
  const span = b.t - a.t;
  if (span <= 0) return b.v;
  const u = clamp((time - a.t) / span);
  const curved = ease(a.ease || defaultEase, u);
  return a.v + (b.v - a.v) * curved;
}

/**
 * Sample a raw track map at `time` seconds.
 * Tracks may address bones directly (`"upperArm.R"`) or root channels
 * (`"root.x"`, `"root.y"`, `"root.rot"`).
 */
function sampleTracks(tracks = {}, time, defaultEase = DEFAULT_EASE) {
  const rotations = {};
  const root = { x: 0, y: 0, rot: 0 };
  for (const [channel, keys] of Object.entries(tracks)) {
    const value = sampleKeys(keys, time, defaultEase);
    if (channel.startsWith('root.')) {
      const prop = channel.slice(5);
      if (prop in root) root[prop] = value;
      continue;
    }
    rotations[channel] = (rotations[channel] || 0) + value;
  }
  return { rotations, root };
}

class AnimationClip {
  /**
   * @param {object} def
   * @param {string} def.id
   * @param {string} [def.name]
   * @param {number} def.duration seconds
   * @param {'loop'|'once'|'pingpong'} [def.loop]
   * @param {object} def.tracks channel -> keyframes
   * @param {Array} [def.events] [{ time, name, data }]
   * @param {string} [def.ease] default segment easing
   * @param {object} [def.meta] free-form metadata (category, tags, source...)
   */
  constructor(def = {}) {
    if (!def.id) throw new Error('AnimationClip requires an id');
    this.id = def.id;
    this.name = def.name || def.id;
    this.duration = Number(def.duration) || 0.5;
    this.loop = LOOP_MODES.includes(def.loop) ? def.loop : 'loop';
    this.speed = Number(def.speed) || 1;
    this.ease = def.ease || DEFAULT_EASE;
    this.meta = { ...(def.meta || {}) };
    this.events = (def.events || []).map((e) => ({ time: Number(e.time) || 0, name: e.name, data: e.data })).sort((a, b) => a.time - b.time);
    this.tracks = {};
    for (const [channel, keys] of Object.entries(def.tracks || {})) {
      const normalized = normalizeKeys(keys);
      if (normalized.length) this.tracks[channel] = normalized;
    }
    this.channels = Object.keys(this.tracks);
  }

  /** Playback time for a raw (already accumulated) clock value. */
  localTime(rawTime) {
    const d = this.duration;
    if (d <= 0) return 0;
    if (this.loop === 'loop') return mod(rawTime, d);
    if (this.loop === 'pingpong') {
      const t = mod(rawTime, d * 2);
      return t > d ? d * 2 - t : t;
    }
    return clamp(rawTime, 0, d);
  }

  /** True when the raw clock passed the end of a non-looping clip. */
  isFinished(rawTime) {
    return this.loop === 'once' && rawTime >= this.duration;
  }

  /**
   * Sample a full pose. Missing channels are filled from `base` (the neutral
   * stance by default) so blending and rendering always see every bone.
   */
  sample(time, options = {}) {
    const base = options.base === undefined ? BASIC_POSE : options.base;
    const t = options.normalize === false ? time : this.localTime(time);
    const { rotations, root } = sampleTracks(this.tracks, t, this.ease);
    const merged = {};
    for (const [bone, value] of Object.entries(base || {})) merged[bone] = value;
    for (const [bone, value] of Object.entries(rotations)) merged[bone] = (merged[bone] || 0) + value;
    const baseRoot = options.baseRoot || { x: 0, y: 0, rot: 0 };
    return {
      root: { x: baseRoot.x + root.x, y: baseRoot.y + root.y, rot: baseRoot.rot + root.rot },
      rotations: merged,
      clip: this.id,
      time: t,
      alpha: 1,
    };
  }

  /** Events in the raw-time window (prev, next]; handles loop wrap. */
  eventsBetween(prevTime, nextTime) {
    if (!this.events.length) return [];
    const d = this.duration;
    const out = [];
    if (this.loop === 'once') {
      for (const e of this.events) if (e.time > prevTime && e.time <= nextTime) out.push(e);
      return out;
    }
    if (nextTime >= prevTime && nextTime - prevTime < d) {
      for (const e of this.events) if (e.time > prevTime && e.time <= nextTime) out.push(e);
      return out;
    }
    // wrapped or skipped a whole cycle
    const span = nextTime - prevTime;
    if (span >= d) return this.events.slice();
    const from = mod(prevTime, d);
    const to = mod(nextTime, d);
    for (const e of this.events) {
      if ((from < to && e.time > from && e.time <= to) || (from >= to && (e.time > from || e.time <= to))) {
        out.push(e);
      }
    }
    return out;
  }

  toJSON() {
    const tracks = {};
    for (const [channel, keys] of Object.entries(this.tracks)) {
      tracks[channel] = keys.map((k) => (k.ease ? [k.t, k.v, k.ease] : [k.t, k.v]));
    }
    return {
      format: CLIP_FORMAT,
      version: CLIP_VERSION,
      id: this.id,
      name: this.name,
      duration: this.duration,
      loop: this.loop,
      speed: this.speed,
      ease: this.ease,
      ...(this.meta && Object.keys(this.meta).length ? { meta: this.meta } : {}),
      ...(this.events.length ? { events: this.events } : {}),
      tracks,
    };
  }

  static fromJSON(json) {
    const data = typeof json === 'string' ? JSON.parse(json) : json;
    if (data.format && data.format !== CLIP_FORMAT) {
      throw new Error(`Unsupported clip format "${data.format}" (expected "${CLIP_FORMAT}")`);
    }
    return new AnimationClip(data);
  }
}

/** Author a clip from plain data and get an AnimationClip back. */
function defineClip(def) {
  return new AnimationClip(def);
}

/** Build a clip from a list of `[time, pose]` keyframes (authoring sugar). */
function clipFromPoses(id, keys, options = {}) {
  const tracks = {};
  const sorted = keys.slice().sort((a, b) => a[0] - b[0]);
  for (const [time, pose] of sorted) {
    const rot = pose.rotations || pose;
    for (const [bone, value] of Object.entries(rot)) {
      (tracks[bone] = tracks[bone] || []).push([time, value, pose.ease]);
    }
    if (pose.root) {
      for (const prop of ['x', 'y', 'rot']) {
        if (pose.root[prop] !== undefined) {
          (tracks[`root.${prop}`] = tracks[`root.${prop}`] || []).push([time, pose.root[prop], pose.ease]);
        }
      }
    }
  }
  const duration = options.duration || sorted[sorted.length - 1][0] || 1;
  return new AnimationClip({ id, name: options.name || id, duration, ...options, tracks });
}

/** Structural validation used by the asset builders and by CI. */
function validateClip(json) {
  const errors = [];
  const warnings = [];
  const data = typeof json === 'string' ? JSON.parse(json) : json;
  if (!data || typeof data !== 'object') return { ok: false, errors: ['clip is not an object'], warnings };
  if (!data.id) errors.push('missing id');
  if (!(Number(data.duration) > 0)) errors.push('duration must be > 0');
  if (data.loop && !LOOP_MODES.includes(data.loop)) errors.push(`invalid loop mode "${data.loop}"`);
  if (!data.tracks || typeof data.tracks !== 'object') errors.push('missing tracks');
  else {
    for (const [channel, keys] of Object.entries(data.tracks)) {
      if (!Array.isArray(keys) || keys.length === 0) {
        errors.push(`track "${channel}" has no keys`);
        continue;
      }
      let last = -Infinity;
      for (const key of keys) {
        const t = Array.isArray(key) ? Number(key[0]) : Number(key.time);
        const v = Array.isArray(key) ? Number(key[1]) : Number(key.value);
        if (!Number.isFinite(t) || !Number.isFinite(v)) {
          errors.push(`track "${channel}" has a non-numeric key`);
          break;
        }
        if (t < last - 1e-9) warnings.push(`track "${channel}" keys are not sorted`);
        if (t > data.duration + 1e-6) errors.push(`track "${channel}" key at ${t}s exceeds duration ${data.duration}s`);
        last = t;
      }
    }
  }
  for (const e of data.events || []) {
    if (!e.name) errors.push('event without a name');
    if (Number(e.time) > (Number(data.duration) || 0) + 1e-6) errors.push(`event "${e.name}" is past the clip duration`);
  }
  if (!data.meta || !data.meta.license) warnings.push('no meta.license declared');
  return { ok: errors.length === 0, errors, warnings };
}

// ---- src/blend.js ----------------------------------------------------
// SPDX-License-Identifier: MIT
// Pose blending and a small animation mixer (crossfades, additive layers,
// per-layer speed control). This is what keeps transitions fluid instead of
// snapping between mannequin poses.

function clonePose(pose) {
  return {
    root: { x: pose.root?.x || 0, y: pose.root?.y || 0, rot: pose.root?.rot || 0 },
    rotations: { ...(pose.rotations || {}) },
  };
}

/** Linear blend: weight 0 returns `a`, weight 1 returns `b`. */
function blendPoses(a, b, weight) {
  const w = clamp(weight);
  const rotations = {};
  for (const key of new Set([...Object.keys(a.rotations || {}), ...Object.keys(b.rotations || {})])) {
    // Angles take the shortest arc so a 350° spin blend does not unwind.
    rotations[key] = lerpAngle(a.rotations?.[key] || 0, b.rotations?.[key] || 0, w);
  }
  return {
    root: {
      x: lerp(a.root?.x || 0, b.root?.x || 0, w),
      y: lerp(a.root?.y || 0, b.root?.y || 0, w),
      rot: lerpAngle(a.root?.rot || 0, b.root?.rot || 0, w),
    },
    rotations,
  };
}

/** Additive layering: adds `layer`'s deltas on top of `base`. */
function addPoses(base, layer, weight = 1) {
  const rotations = { ...(base.rotations || {}) };
  for (const [bone, value] of Object.entries(layer.rotations || {})) {
    const rest = BASIC_POSE[bone] ?? 0;
    const delta = value - rest;
    rotations[bone] = (rotations[bone] ?? rest) + delta * weight;
  }
  return {
    root: {
      x: (base.root?.x || 0) + (layer.root?.x || 0) * weight,
      y: (base.root?.y || 0) + (layer.root?.y || 0) * weight,
      rot: (base.root?.rot || 0) + (layer.root?.rot || 0) * weight,
    },
    rotations,
  };
}

/**
 * Weighted multi-pose blend. Accepts `[{ pose, weight, additive }]`.
 * Non-additive layers share their weight, additive layers scale their deltas.
 */
function blendLayerList(layers, fallback = { root: { x: 0, y: 0, rot: 0 }, rotations: { ...BASIC_POSE } }) {
  let total = 0;
  for (const layer of layers) if (!layer.additive) total += layer.weight;
  let result = null;
  if (total <= 0.0001) {
    result = clonePose(fallback);
  } else {
    let accumulated = 0;
    for (const layer of layers) {
      if (layer.additive) continue;
      accumulated += layer.weight;
      result = result
        ? blendPoses(result, layer.pose, layer.weight / accumulated)
        : clonePose({ root: layer.pose.root, rotations: { ...layer.pose.rotations } });
    }
  }
  for (const layer of layers) {
    if (!layer.additive) continue;
    result = addPoses(result, layer.pose, layer.weight);
  }
  return result;
}

/**
 * A layered clip player.
 *
 * ```js
 * const mixer = new AnimationMixer({ skeleton });
 * const idle = mixer.play(idleClip, { loop: true });
 * mixer.play(runClip, { weight: 0.4, additive: false, fadeIn: 0.2 });
 * mixer.update(dt);
 * renderer.draw(mixer.pose);
 * ```
 */
class AnimationMixer extends Emitter {
  constructor({ skeleton, basePose = BASIC_POSE } = {}) {
    super();
    this.skeleton = skeleton || null;
    this.basePose = basePose;
    this.layers = [];
    this.events = [];
    this._pose = null;
    this._dirty = true;
  }

  /**
   * Add a clip layer.
   * @returns {object} layer handle for `stop`/`setWeight`
   */
  play(clip, options = {}) {
    const instance = clip instanceof AnimationClip ? clip : new AnimationClip(clip);
    const layer = {
      id: options.id || instance.id,
      clip: instance,
      time: options.time || 0,
      speed: options.speed ?? instance.speed ?? 1,
      weight: options.weight ?? 1,
      targetWeight: options.weight ?? 1,
      fadeIn: options.fadeIn ?? 0,
      fadeOut: 0,
      additive: !!options.additive,
      loop: options.loop || instance.loop,
      age: 0,
      finished: false,
      removed: false,
    };
    layer.time = options.startTime ?? layer.time;
    if (layer.fadeIn > 0) layer.weight = 0;
    this.layers.push(layer);
    this._dirty = true;
    this.emit('play', layer);
    return layer;
  }

  setWeight(layer, weight, fade = 0) {
    if (!layer || layer.removed) return this;
    layer.targetWeight = weight;
    if (fade > 0) {
      layer.fadeIn = fade;
      layer.age = 0;
    } else {
      layer.weight = weight;
    }
    this._dirty = true;
    return this;
  }

  stop(layer, fadeOut = 0) {
    if (!layer || layer.removed) return this;
    if (fadeOut <= 0) {
      layer.removed = true;
      this.layers = this.layers.filter((l) => l !== layer);
    } else {
      layer.fadeOut = fadeOut;
      layer.fadeAge = 0;
      layer.weightAtFadeOut = layer.weight;
      layer.targetWeight = 0;
    }
    this._dirty = true;
    return this;
  }

  stopAll(fadeOut = 0) {
    for (const layer of [...this.layers]) this.stop(layer, fadeOut);
    return this;
  }

  /** Time until the first non-looping layer finishes (or Infinity). */
  get remaining() {
    let best = Infinity;
    for (const l of this.layers) {
      if (l.loop === 'once') best = Math.min(best, Math.max(0, l.clip.duration - l.time) / (l.speed || 1));
    }
    return best;
  }

  update(dt) {
    const events = [];
    for (const layer of this.layers) {
      if (layer.removed) continue;
      const clip = layer.clip;
      const speed = layer.speed || 1;
      layer.age += dt;
      const prevRaw = layer.time;
      layer.time += dt * speed;

      if (layer.loop === 'once' && layer.time >= clip.duration) {
        layer.finished = true;
        this.emit('finished', layer);
        if (layer.hold !== true) layer.time = clip.duration;
      }
      const raw = layer.time;
      const found = clip.eventsBetween(prevRaw, raw);
      for (const ev of found) events.push({ ...ev, layer: layer.id, clip: clip.id });
      if (layer.loop !== 'once' && layer.time > clip.duration) {
        this.emit('loop', layer);
        if (layer.loop === 'once') layer.time = clip.duration;
      }

      if (layer.fadeIn > 0) {
        layer.weight = clamp(layer.age / layer.fadeIn) * layer.targetWeight;
        if (layer.age >= layer.fadeIn) {
          layer.fadeIn = 0;
          layer.weight = layer.targetWeight;
        }
      }
      if (layer.fadeOut > 0) {
        layer.fadeAge += dt;
        layer.weight = Math.max(0, 1 - layer.fadeAge / layer.fadeOut) * (layer.weightAtFadeOut ?? layer.weight);
        if (layer.fadeAge >= layer.fadeOut) layer.removed = true;
      }
    }

    if (this.layers.some((l) => l.removed)) this.layers = this.layers.filter((l) => !l.removed);
    this.events = events;
    this._dirty = true;
    return events;
  }

  /** The blended pose of every active layer. */
  get pose() {
    if (!this._dirty && this._pose) return this._pose;
    const fallback = { root: { x: 0, y: 0, rot: 0 }, rotations: { ...this.basePose } };
    const layers = this.layers
      .filter((l) => !l.removed && l.weight > 0.0001)
      .map((l) => ({
        pose: l.clip.sample(l.time, { base: this.basePose }),
        weight: l.weight,
        additive: l.additive,
        id: l.id,
      }));
    this._pose = blendLayerList(layers, fallback);
    this._dirty = false;
    return this._pose;
  }

  /** Clip ids currently contributing, with weights — handy for debug overlays. */
  get debugLayers() {
    return this.layers
      .filter((l) => !l.removed && l.weight > 0.001)
      .map((l) => ({ id: l.id, weight: Number(l.weight.toFixed(3)), time: Number(l.time.toFixed(3)), additive: l.additive }));
  }
}

// ---- src/state-machine.js --------------------------------------------
// SPDX-License-Identifier: MIT
// Declarative animation state machine with crossfaded transitions, parameters
// and triggers. States map to clips; transitions describe *why* to leave a
// state, which keeps gameplay code free of animation bookkeeping.

function compare(actual, spec) {
  if (spec === undefined) return true;
  if (typeof spec === 'function') return !!spec(actual);
  return actual === spec;
}

/**
 * Evaluate a transition condition.
 * Supported shapes:
 *   { param: 'speed', gte: 2 }
 *   { param: 'grounded', equals: false }
 *   { trigger: 'attack' }              // consumed when the transition fires
 *   { finished: true }                 // non-looping clip reached its end
 *   { time: 0.25 }                     // state time >= 0.25s
 *   { all: [...] } / { any: [...] }
 *   (sm, state) => boolean
 */
function evaluateCondition(when, sm, state) {
  if (!when) return false;
  if (typeof when === 'function') return !!when(sm, state);
  if (Array.isArray(when)) return when.every((w) => evaluateCondition(w, sm, state));
  if (when.all) return when.all.every((w) => evaluateCondition(w, sm, state));
  if (when.any) return when.any.some((w) => evaluateCondition(w, sm, state));
  if (when.not) return !evaluateCondition(when.not, sm, state);

  let ok = true;
  if (when.trigger !== undefined) ok = ok && !!sm.parameters[when.trigger];
  if (when.param !== undefined) {
    const value = sm.parameters[when.param];
    if ('equals' in when) ok = ok && value === when.equals;
    if ('not' in when) ok = ok && value !== when.not;
    if ('gte' in when) ok = ok && Number(value) >= when.gte;
    if ('gt' in when) ok = ok && Number(value) > when.gt;
    if ('lte' in when) ok = ok && Number(value) <= when.lte;
    if ('lt' in when) ok = ok && Number(value) < when.lt;
    if ('in' in when) ok = ok && when.in.includes(value);
    if ('test' in when) ok = ok && compare(value, when.test);
  }
  if (when.finished !== undefined && state) ok = ok && !!state.finished === !!when.finished;
  if (when.time !== undefined && state) ok = ok && state.time >= when.time;
  return ok;
}

class AnimationStateMachine extends Emitter {
  /**
   * @param {object} options
   * @param {object} options.states  name -> { clip, loop, speed, fadeIn, next, transitions: [] }
   * @param {string} options.initial
   * @param {object} [options.clips] id -> AnimationClip | clip JSON
   */
  constructor(options = {}) {
    super();
    this.skeleton = options.skeleton || defaultSkeleton;
    this.basePose = options.basePose || BASIC_POSE;
    this.parameters = { ...(options.parameters || {}) };
    this._triggers = new Set();

    this.clips = new Map();
    for (const [id, clip] of Object.entries(options.clips || {})) this.addClip(id, clip);

    this.states = new Map();
    for (const [name, config] of Object.entries(options.states || {})) {
      this.states.set(name, {
        name,
        clip: config.clip,
        loop: config.loop || 'loop',
        speed: config.speed ?? 1,
        fadeIn: config.fadeIn ?? 0.12,
        next: config.next || null,
        interruptible: config.interruptible !== false,
        transitions: (config.transitions || [])
          .map((tr) => ({ duration: 0.1, priority: 0, ...tr }))
          .sort((a, b) => b.priority - a.priority),
        meta: config.meta || {},
        onEnter: config.onEnter,
        onExit: config.onExit,
        onUpdate: config.onUpdate,
      });
    }

    this.initial = options.initial || this.states.keys().next().value;
    this.state = null;
    this.current = null;
    this.outgoing = null;
    this.fade = { active: false, duration: 0, elapsed: 0, weight: 1 };
    this.events = [];
    this._pose = null;
    this._dirty = true;
    this.elapsed = 0;

    if (this.initial) this.reset(this.initial);
  }

  addClip(id, clip) {
    this.clips.set(id, clip instanceof AnimationClip ? clip : new AnimationClip(clip));
    return this;
  }

  resolveClip(nameOrClip) {
    if (!nameOrClip) return null;
    if (nameOrClip instanceof AnimationClip) return nameOrClip;
    const found = this.clips.get(nameOrClip);
    if (!found) throw new Error(`AnimationStateMachine: unknown clip "${nameOrClip}"`);
    return found;
  }

  get pose() {
    if (!this._dirty && this._pose) return this._pose;
    let pose;
    if (this.outgoing && this.fade.weight < 1) {
      const from = this._sampleState(this.outgoing);
      const to = this._sampleState(this.current);
      pose = blendPoses(from, to, ease('easeInOutSine', this.fade.weight));
    } else {
      pose = this._sampleState(this.current);
    }
    this._pose = pose;
    this._dirty = false;
    return pose;
  }

  _sampleState(state) {
    if (!state || !state.clip) return { root: { x: 0, y: 0, rot: 0 }, rotations: { ...this.basePose } };
    return state.clip.sample(state.time, { base: this.basePose });
  }

  get normalizedTime() {
    if (!this.current || !this.current.clip) return 0;
    const d = this.current.clip.duration || 1;
    return clamp(this.current.time / d);
  }

  get clipId() {
    return this.current?.clip?.id || null;
  }

  setParameter(name, value) {
    this.parameters[name] = value;
    return this;
  }

  setParameters(values) {
    Object.assign(this.parameters, values);
    return this;
  }

  getParameter(name) {
    return this.parameters[name];
  }

  /** Fire a one-frame trigger used by `{ trigger: 'name' }` conditions. */
  trigger(name) {
    this.parameters[name] = true;
    this._triggers.add(name);
    return this;
  }

  /** Jump to a state. `duration: 0` snaps without a crossfade. */
  transitionTo(name, options = {}) {
    const config = this.states.get(name);
    if (!config) throw new Error(`AnimationStateMachine: unknown state "${name}"`);
    const clip = this.resolveClip(config.clip);
    const duration = options.duration !== undefined ? options.duration : config.fadeIn;
    const from = this.current;

    if (from && from.config.onExit) from.config.onExit(this, from);
    if (options.restart === false && from && from.name === name) return this;

    this.outgoing = from ? { ...from } : null;
    this.current = {
      name,
      config,
      clip,
      time: options.time || 0,
      speed: options.speed ?? config.speed,
      finished: false,
      enteredAt: this.elapsed,
    };
    this.state = name;
    this.fade = { active: duration > 0 && !!this.outgoing, duration, elapsed: 0, weight: duration > 0 ? 0 : 1 };
    this._dirty = true;
    if (config.onEnter) config.onEnter(this, this.current);
    this.emit('enter', { state: name, from: from?.name || null, clip: clip?.id });
    this.emit('transition', { from: from?.name || null, to: name, duration });
    return this;
  }

  reset(name = this.initial) {
    this.outgoing = null;
    this.current = null;
    if (name) this.transitionTo(name, { duration: 0 });
    else this.state = null;
    return this;
  }

  _advance(state, dt, allowAutoNext = false) {
    if (!state || !state.clip) return;
    const prev = state.time;
    state.time += dt * (state.speed || 1);
    const clip = state.clip;
    const found = clip.eventsBetween(prev, state.time);
    for (const ev of found) this.events.push({ ...ev, state: state.name, clip: clip.id });
    if (clip.loop === 'once' && state.time >= clip.duration) {
      if (!state.finished) {
        state.finished = true;
        this.emit('finished', { state: state.name, clip: clip.id });
      }
      if (state.config.next && allowAutoNext) this.transitionTo(state.config.next);
    }
    if (clip.loop === 'loop' && state.time > clip.duration) {
      this.emit('loop', { state: state.name });
    }
  }

  update(dt) {
    if (!this.current) return this.pose;
    this.events = [];
    this.elapsed += dt;
    this._advance(this.current, dt, true);
    if (this.outgoing) {
      this._advance(this.outgoing, dt);
      if (this.fade.active) {
        this.fade.elapsed += dt;
        this.fade.weight = clamp(this.fade.elapsed / Math.max(0.0001, this.fade.duration));
        if (this.fade.weight >= 1) {
          this.fade.active = false;
          this.outgoing = null;
        }
      }
    }
    this._dirty = true;

    // Automatic transition out of the current state.
    if (this.current.config.onUpdate) this.current.config.onUpdate(this, this.current);
    if (this.current.config.interruptible) {
      for (const transition of this.current.config.transitions) {
        if (evaluateCondition(transition.when, this, this.current)) {
          this.transitionTo(transition.to, { duration: transition.duration });
          break;
        }
      }
    }

    // Triggers live for exactly one update tick.
    for (const name of this._triggers) this.parameters[name] = false;
    this._triggers.clear();

    return this.pose;
  }
}

/** Convenience: build a state machine from a clip list plus a transition table. */
function createStateMachine({ clips = [], states = [], initial, parameters, skeleton }) {
  const clipMap = {};
  for (const clip of clips) clipMap[clip.id || clip.name] = clip;
  const stateMap = {};
  for (const state of states) stateMap[state.name] = state;
  return new AnimationStateMachine({ clips: clipMap, states: stateMap, initial, parameters, skeleton });
}

// ---- src/procedural.js -----------------------------------------------
// SPDX-License-Identifier: MIT
// Procedural animation: continuous, speed-driven locomotion that never repeats
// a baked frame. Useful when a game needs walk/run/sprint at arbitrary speeds,
// or when a clip needs secondary motion on top of it.

function withBase(rotations) {
  return { root: { x: 0, y: 0, rot: 0 }, rotations: { ...BASIC_POSE, ...rotations } };
}

/** One leg of a side-view gait cycle. `phase` wraps at 1. */
function legCycle(phase, { swing = 26, kneeBend = 34, footFollow = 0.8 } = {}) {
  const p = mod(phase, 1);
  const swingTerm = Math.cos(p * TAU);
  const thigh = -swing * swingTerm;
  const knee = 5 + kneeBend * Math.max(0, Math.sin((p - 0.55) * TAU));
  const foot = -(thigh + knee) * footFollow;
  return { thigh, knee, foot };
}

/**
 * A walking pose for gait phase 0..1.
 * Left leg leads at phase 0; the contralateral arm swings forward with it.
 */
function buildWalkPose(phase = 0, options = {}) {
  const {
    stride = 1,
    armSwing = 1,
    bob = 2.2,
    lean = 3,
    kneeBend = 34,
  } = options;
  const p = mod(phase, 1);
  const legL = legCycle(p, { swing: 24 * stride, kneeBend });
  const legR = legCycle(p + 0.5, { swing: 24 * stride, kneeBend });
  const armAmp = 20 * armSwing;
  const armCos = Math.cos(p * TAU);
  const bobY = -bob * Math.abs(Math.sin(p * TAU));
  const sway = Math.sin(p * TAU) * 1.6 * armSwing;

  return {
    root: { x: 0, y: bobY, rot: lean },
    rotations: {
      ...BASIC_POSE,
      'thigh.L': legL.thigh,
      'shin.L': legL.knee,
      'foot.L': legL.foot,
      'thigh.R': legR.thigh,
      'shin.R': legR.knee,
      'foot.R': legR.foot,
      'upperArm.R': -armAmp * armCos,
      'foreArm.R': -18 - 10 * Math.max(0, -armCos),
      'upperArm.L': armAmp * armCos,
      'foreArm.L': -18 - 10 * Math.max(0, armCos),
      'spine': 2 + sway * 0.3,
      'chest': -1 - sway * 0.2,
      'neck': 1,
      'head': -sway * 0.5,
    },
  };
}

/** A running pose: longer stride, forward lean, elbows bent, two flight phases. */
function buildRunPose(phase = 0, options = {}) {
  const {
    stride = 1.5,
    armSwing = 1.6,
    bob = 5,
    lean = 13,
    kneeBend = 62,
  } = options;
  const p = mod(phase, 1);
  const legL = legCycle(p, { swing: 30 * stride, kneeBend });
  const legR = legCycle(p + 0.5, { swing: 30 * stride, kneeBend });
  const armAmp = 34 * armSwing;
  const armCos = Math.cos(p * TAU);
  const bobY = -bob * (0.5 - 0.5 * Math.cos(p * TAU * 2));

  return {
    root: { x: 0, y: bobY, rot: lean },
    rotations: {
      ...BASIC_POSE,
      'thigh.L': legL.thigh - 6,
      'shin.L': legL.knee,
      'foot.L': legL.foot,
      'thigh.R': legR.thigh - 6,
      'shin.R': legR.knee,
      'foot.R': legR.foot,
      'upperArm.R': -armAmp * armCos - 8,
      'foreArm.R': -70 - 15 * armCos,
      'upperArm.L': armAmp * armCos - 8,
      'foreArm.L': -70 + 15 * armCos,
      'hand.R': -10,
      'hand.L': -10,
      'spine': 3,
      'chest': -2,
      'neck': 2,
      'head': -3,
    },
  };
}

/** Breathing idle with a slow weight shift — no baked keyframes needed. */
function buildIdlePose(time = 0, options = {}) {
  const { breath = 1, sway = 1, speed = 1 } = options;
  const t = time * speed;
  const b = Math.sin(t * 1.7) * breath;
  const s = Math.sin(t * 0.55) * sway;
  const s2 = Math.sin(t * 0.55 + 1.2) * sway;
  return {
    root: { x: 0, y: -0.6 * Math.abs(Math.sin(t * 1.7)), rot: 0 },
    rotations: {
      ...BASIC_POSE,
      spine: 2 - b * 0.8 + s * 0.6,
      chest: -1 + b * 1.2,
      neck: 1 - b * 0.4,
      head: -s * 1.2,
      'upperArm.L': -9 + s2 * 1.4,
      'foreArm.L': -12 - b * 2,
      'upperArm.R': 7 - s2 * 1.4,
      'foreArm.R': -16 + b * 2,
      'thigh.L': -4 + s * 0.5,
      'thigh.R': 3 - s * 0.5,
      'shin.L': 7,
      'shin.R': 4,
    },
  };
}

/** Airborne pose: tuck on the way up, reach on the way down. */
function buildAirPose(vy = 0, options = {}) {
  const rise = clamp(-vy / (options.vyScale || 600), -1, 1);
  return {
    root: { x: 0, y: 0, rot: lerp(-4, 8, rise) },
    rotations: {
      ...BASIC_POSE,
      'thigh.L': -38 - rise * 12,
      'shin.L': 55 + rise * 20,
      'foot.L': 12,
      'thigh.R': 12 - rise * 18,
      'shin.R': 26,
      'foot.R': -6,
      'upperArm.L': 26,
      'foreArm.L': -24,
      'upperArm.R': -42,
      'foreArm.R': -52,
      'spine': 3,
      'chest': -2,
      'neck': 3,
      'head': -2,
    },
  };
}

/**
 * Speed-driven locomotion: idle <-> walk <-> run <-> sprint, cross-dissolved
 * continuously and smoothed so no discontinuity is visible when the speed
 * changes abruptly.
 */
class ProceduralLocomotion {
  constructor(options = {}) {
    this.strideLength = options.strideLength || 62; // px of travel per gait cycle
    this.smoothing = options.smoothing ?? 14;
    this.phase = 0;
    this.clock = 0;
    this.grounded = true;
    this.airTime = 0;
    this.pose = withBase({});
    this.blend = 0;
    this.speed = 0;
  }

  update(dt, state = {}) {
    const speed = Math.max(0, state.speed || 0);
    const grounded = state.grounded !== false;
    this.clock += dt;
    this.speed = speed;
    this.airTime = grounded ? 0 : this.airTime + dt;

    // Gait advances with distance travelled, not with time, so the feet never
    // skate: at any speed the walk keeps the same stride length.
    this.phase = mod(this.phase + (speed * dt) / this.strideLength, 1);

    let target;
    if (!grounded && this.airTime > 0.06) {
      target = buildAirPose(state.vy || 0);
    } else if (speed < 2) {
      target = buildIdlePose(this.clock, state.idle || {});
    } else {
      const walk = buildWalkPose(this.phase, { stride: 1 });
      const run = buildRunPose(this.phase, {});
      const runBlend = clamp((speed - this.strideLength * 0.55) / (this.strideLength * 0.9));
      const rotations = {};
      for (const bone of Object.keys(BASIC_POSE)) {
        rotations[bone] = lerp(walk.rotations[bone] ?? BASIC_POSE[bone], run.rotations[bone] ?? BASIC_POSE[bone], runBlend);
      }
      target = {
        root: {
          x: lerp(walk.root.x, run.root.x, runBlend),
          y: lerp(walk.root.y, run.root.y, runBlend),
          rot: lerp(walk.root.rot, run.root.rot, runBlend),
        },
        rotations,
      };
      this.blend = runBlend;
    }

    const lambda = this.smoothing;
    const smoothed = { root: { ...target.root }, rotations: {} };
    for (const [bone, value] of Object.entries(target.rotations)) {
      smoothed.rotations[bone] = damp(this.pose.rotations[bone] ?? value, value, lambda, dt);
    }
    smoothed.root.x = damp(this.pose.root.x, target.root.x, lambda, dt);
    smoothed.root.y = damp(this.pose.root.y, target.root.y, lambda, dt);
    smoothed.root.rot = damp(this.pose.root.rot, target.root.rot, lambda, dt);
    this.pose = smoothed;
    this.grounded = grounded;
    return this.pose;
  }
}

/** Critically damped spring, for tails, weapons and secondary limb motion. */
class Spring {
  constructor(value = 0, { stiffness = 120, damping = 18, mass = 1 } = {}) {
    this.value = value;
    this.target = value;
    this.velocity = 0;
    this.stiffness = stiffness;
    this.damping = damping;
    this.mass = mass;
  }

  update(target, dt) {
    this.target = target;
    const force = (target - this.value) * this.stiffness;
    const dampingForce = -this.velocity * this.damping;
    const accel = (force + dampingForce) / this.mass;
    this.velocity += accel * dt;
    this.value += this.velocity * dt;
    return this.value;
  }

  impulse(amount) {
    this.velocity += amount;
    return this;
  }
}

/**
 * Secondary motion: a small spring network that lags selected bones behind the
 * body's world-space velocity. Add it on top of any clip for extra fluidity.
 */
class SecondaryMotion {
  constructor({ bones = { 'head': 0.35, 'hand.R': 0.5, 'hand.L': 0.4 }, stiffness = 90, damping = 14 } = {}) {
    this.springs = {};
    for (const [bone, scale] of Object.entries(bones)) {
      this.springs[bone] = { spring: new Spring(0, { stiffness, damping }), scale, axis: 'x' };
    }
  }

  /** @param {{x:number,y:number}} velocity world velocity in px/s */
  update(dt, velocity = { x: 0, y: 0 }) {
    for (const [bone, entry] of Object.entries(this.springs)) {
      const target = clamp(-velocity.x / 520, -1, 1) * 12 * entry.scale;
      entry.spring.update(target, dt);
      entry.value = entry.spring.value;
    }
    return this;
  }

  apply(pose) {
    const rotations = { ...pose.rotations };
    for (const [bone, entry] of Object.entries(this.springs)) {
      rotations[bone] = (rotations[bone] ?? BASIC_POSE[bone] ?? 0) + (entry.value || 0);
    }
    return { root: { ...pose.root }, rotations };
  }
}

/** One-call helper for procedural poses by name. */
function proceduralPose(kind, time, options = {}) {
  if (kind === 'idle') return buildIdlePose(time, options);
  if (kind === 'walk') return buildWalkPose(time, options);
  if (kind === 'run') return buildRunPose(time, options);
  if (kind === 'air') return buildAirPose(options.vy || 0, options);
  return buildIdlePose(time, options);
}

// ---- src/renderer-canvas.js ------------------------------------------
// SPDX-License-Identifier: MIT
// Canvas 2D renderer: tapered round-capped limbs, depth-dimmed far limbs and
// optional motion trails. Deliberately dependency free so it drops into any
// HTML5 game loop.

const CANVAS_STYLE = {
  stroke: '#f2f5f9',
  farStroke: '#7f8a9b',
  headFill: '#f2f5f9',
  headStroke: 'rgba(0,0,0,0.35)',
  joint: 'rgba(20,24,31,0.55)',
  lineScale: 1,
  headScale: 1,
  alpha: 1,
  groundShadow: 'rgba(0,0,0,0.35)',
  gravityLine: 'rgba(120,170,255,0.35)',
};

function parseColor(hex) {
  if (typeof hex !== 'string') return null;
  const clean = hex.replace('#', '');
  if (clean.length !== 6 && clean.length !== 3) return null;
  const full = clean.length === 3 ? clean.split('').map((c) => c + c).join('') : clean;
  return {
    r: parseInt(full.slice(0, 2), 16),
    g: parseInt(full.slice(2, 4), 16),
    b: parseInt(full.slice(4, 6), 16),
  };
}

function mixColor(a, b, t) {
  const ca = parseColor(a);
  const cb = parseColor(b);
  if (!ca || !cb) return t < 0.5 ? a : b;
  const r = Math.round(lerp(ca.r, cb.r, t));
  const g = Math.round(lerp(ca.g, cb.g, t));
  const bl = Math.round(lerp(ca.b, cb.b, t));
  return `rgb(${r}, ${g}, ${bl})`;
}

class CanvasRenderer {
  constructor(target, options = {}) {
    this.canvas = target && target.canvas ? target.canvas : target;
    this.ctx = target && target.canvas ? target : target && target.getContext ? target.getContext('2d') : null;
    if (!this.ctx) throw new Error('CanvasRenderer needs a <canvas> or a 2D context');
    this.skeleton = options.skeleton || defaultSkeleton;
    this.style = { ...CANVAS_STYLE, ...(options.style || {}) };
    this.width = this.canvas.width || 0;
    this.height = this.canvas.height || 0;
  }

  /** Resize the backing store for the device pixel ratio. Returns css size. */
  resize(width, height, dpr = typeof window !== 'undefined' ? window.devicePixelRatio || 1 : 1) {
    this.canvas.width = Math.round(width * dpr);
    this.canvas.height = Math.round(height * dpr);
    if (this.canvas.style) {
      this.canvas.style.width = `${width}px`;
      this.canvas.style.height = `${height}px`;
    }
    this.ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    this.width = width;
    this.height = height;
    this.dpr = dpr;
    return { width, height };
  }

  clear(color) {
    const { ctx } = this;
    ctx.save();
    ctx.setTransform(this.dpr || 1, 0, 0, this.dpr || 1, 0, 0);
    ctx.clearRect(0, 0, this.width || this.canvas.width, this.height || this.canvas.height);
    if (color) {
      ctx.fillStyle = color;
      ctx.fillRect(0, 0, this.width || this.canvas.width, this.height || this.canvas.height);
    }
    ctx.restore();
  }

  /**
   * Draw a pose.
   * @param {object} pose
   * @param {object} [options]
   * @param {number} [options.x] screen x of the hip
   * @param {number} [options.y] screen y of the hip
   * @param {number} [options.scale]
   * @param {1|-1} [options.facing]
   * @param {number} [options.alpha]
   * @param {number} [options.groundY] draws a contact shadow when provided
   */
  draw(pose, options = {}) {
    const style = { ...this.style, ...(options.style || {}) };
    const { ctx } = this;
    const scale = options.scale ?? 1;
    const facing = options.facing === -1 ? -1 : 1;
    const alpha = clamp((options.alpha ?? 1) * (style.alpha ?? 1));
    if (alpha <= 0.001) return;

    const resolved = this.skeleton.resolve(pose);
    const root = pose.root || { x: 0, y: 0, rot: 0 };

    ctx.save();
    ctx.globalAlpha = alpha;
    ctx.lineCap = 'round';
    ctx.lineJoin = 'round';
    ctx.translate(options.x || 0, options.y || 0);
    ctx.scale(facing * scale, scale);
    ctx.translate(root.x || 0, root.y || 0);

    if (options.groundY !== undefined && style.groundShadow) {
      ctx.save();
      ctx.globalAlpha = alpha * 0.5;
      ctx.fillStyle = style.groundShadow;
      ctx.beginPath();
      ctx.ellipse(0, options.groundY - (options.y || 0), 20, 4.5, 0, 0, Math.PI * 2);
      ctx.fill();
      ctx.restore();
    }

    const lineScale = style.lineScale ?? 1;
    for (const name of this.skeleton.drawOrder) {
      const bone = resolved.bones[name];
      if (!bone || bone.kind === 'root') continue;
      const far = bone.depth === 'far';
      ctx.strokeStyle = far ? style.farStroke : style.stroke;
      ctx.fillStyle = far ? style.farStroke : style.stroke;
      ctx.lineWidth = bone.width * lineScale * (far ? 0.92 : 1);

      if (bone.radius) {
        // Head: a filled circle at the end of the head bone.
        const r = bone.radius * (style.headScale || 1);
        ctx.beginPath();
        ctx.arc(bone.end.x, bone.end.y, r, 0, Math.PI * 2);
        ctx.fillStyle = style.headFill;
        ctx.fill();
        if (style.headStroke) {
          ctx.lineWidth = 1.2;
          ctx.strokeStyle = style.headStroke;
          ctx.stroke();
        }
        // Neck stub from the bone start to the circle edge.
        ctx.beginPath();
        ctx.moveTo(bone.start.x, bone.start.y);
        ctx.lineTo(bone.end.x, bone.end.y);
        ctx.strokeStyle = far ? style.farStroke : style.stroke;
        ctx.lineWidth = bone.width;
        ctx.stroke();
        continue;
      }

      ctx.beginPath();
      ctx.moveTo(bone.start.x, bone.start.y);
      ctx.lineTo(bone.end.x, bone.end.y);
      ctx.stroke();

      if (options.joints) {
        ctx.save();
        ctx.globalAlpha = alpha * 0.5;
        ctx.fillStyle = style.joint;
        ctx.beginPath();
        ctx.arc(bone.end.x, bone.end.y, Math.max(1, bone.width * 0.28), 0, Math.PI * 2);
        ctx.fill();
        ctx.restore();
      }
    }

    if (options.velocityLine && options.velocity) {
      ctx.strokeStyle = style.gravityLine;
      ctx.lineWidth = 2;
      ctx.beginPath();
      ctx.moveTo(0, 0);
      ctx.lineTo(options.velocity.x * 0.08, options.velocity.y * 0.08);
      ctx.stroke();
    }

    ctx.restore();
  }

  /** Draw several poses with a taper; used for motion trails and smears. */
  drawTrail(poses, options = {}) {
    poses.forEach((entry, index) => {
      const t = (index + 1) / poses.length;
      const pose = entry.pose || entry;
      this.draw(pose, {
        ...options,
        alpha: (options.alpha ?? 1) * t * 0.35,
        style: {
          ...(options.style || {}),
          stroke: options.trailColor || mixColor(this.style.stroke, this.style.farStroke, 0.6),
          farStroke: options.trailColor || this.style.farStroke,
          headFill: options.trailColor || this.style.stroke,
        },
      });
    });
  }
}

/**
 * Fixed-length pose history for motion trails / afterimages.
 *
 * ```js
 * const trail = new MotionTrail(14);
 * trail.push(pose);
 * renderer.drawTrail(trail.poses, { x, y, facing, scale });
 * ```
 */
class MotionTrail {
  constructor(length = 12) {
    this.length = length;
    this.poses = [];
  }

  push(pose) {
    this.poses.push({ root: { ...pose.root }, rotations: { ...pose.rotations } });
    while (this.poses.length > this.length) this.poses.shift();
    return this;
  }

  clear() {
    this.poses.length = 0;
    return this;
  }
}

/** Draw a simple ground line with parallax ticks (handy for examples). */
function drawGround(ctx, { width, y, color = '#232a36', tick = '#2f3947' }) {
  ctx.save();
  ctx.strokeStyle = color;
  ctx.lineWidth = 2;
  ctx.beginPath();
  ctx.moveTo(0, y);
  ctx.lineTo(width, y);
  ctx.stroke();
  ctx.strokeStyle = tick;
  ctx.lineWidth = 1;
  for (let x = mod(-performanceLikeTime(), 60); x < width; x += 60) {
    ctx.beginPath();
    ctx.moveTo(x, y);
    ctx.lineTo(x + 14, y + 8);
    ctx.stroke();
  }
  ctx.restore();
}

function performanceLikeTime() {
  if (typeof performance !== 'undefined') return performance.now() * 0.02;
  return Date.now() * 0.02;
}

const blendColor = mixColor;
const rotateDeg = (deg) => deg * DEG2RAD;

// ---- src/renderer-svg.js ---------------------------------------------
// SPDX-License-Identifier: MIT
// SVG output for the same skeleton: a static pose exporter (server or clipboard
// friendly) and a live renderer that updates SVG nodes in the browser.

const SVG_STYLE = {
  stroke: '#0f172a',
  farStroke: '#94a3b8',
  headFill: '#0f172a',
  width: 0,
};

function escapeAttr(value) {
  return String(value).replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;');
}

/**
 * Render a single pose to a standalone SVG string.
 * @param {object} pose
 * @param {object} [options] { width, height, scale, facing, padding, style, background, skeleton }
 */
function poseToSVG(pose, options = {}) {
  const skeleton = options.skeleton || defaultSkeleton;
  const scale = options.scale ?? 1.6;
  const facing = options.facing === -1 ? -1 : 1;
  const style = { ...SVG_STYLE, ...(options.style || {}) };
  const padding = options.padding ?? 16;
  const bounds = skeleton.bounds(pose);
  const width = options.width || Math.ceil(bounds.width * scale + padding * 2);
  const height = options.height || Math.ceil(bounds.height * scale + padding * 2);
  const cx = width / 2;
  // Hip sits at bounds.maxY px above the bottom edge, so the whole figure fits.
  const cy = height - padding - bounds.maxY * scale;
  const root = pose.root || { x: 0, y: 0, rot: 0 };
  const resolved = skeleton.resolve(pose);

  const parts = [];
  parts.push(
    `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${width} ${height}" width="${width}" height="${height}" role="img" aria-label="${escapeAttr(options.label || 'stick figure pose')}">`
  );
  if (options.background) {
    parts.push(`<rect width="${width}" height="${height}" fill="${escapeAttr(options.background)}"/>`);
  }
  parts.push(`<g transform="translate(${cx} ${cy}) scale(${facing * scale} ${scale}) translate(${root.x || 0} ${root.y || 0})" stroke-linecap="round" stroke-linejoin="round" fill="none">`);

  for (const name of skeleton.drawOrder) {
    const bone = resolved.bones[name];
    if (!bone || bone.kind === 'root') continue;
    const far = bone.depth === 'far';
    const color = far ? style.farStroke : style.stroke;
    const widthPx = style.width || bone.width;
    if (bone.radius) {
      parts.push(
        `<circle cx="${bone.end.x.toFixed(2)}" cy="${bone.end.y.toFixed(2)}" r="${bone.radius}" fill="${escapeAttr(style.headFill)}" stroke="none"/>`
      );
      parts.push(
        `<line x1="${bone.start.x.toFixed(2)}" y1="${bone.start.y.toFixed(2)}" x2="${bone.end.x.toFixed(2)}" y2="${bone.end.y.toFixed(2)}" stroke="${escapeAttr(color)}" stroke-width="${widthPx}"/>`
      );
      continue;
    }
    parts.push(
      `<line x1="${bone.start.x.toFixed(2)}" y1="${bone.start.y.toFixed(2)}" x2="${bone.end.x.toFixed(2)}" y2="${bone.end.y.toFixed(2)}" stroke="${escapeAttr(color)}" stroke-width="${widthPx}"/>`
    );
  }
  parts.push('</g></svg>');
  return parts.join('\n');
}

const SVG_NS = 'http://www.w3.org/2000/svg';

/**
 * Live SVG renderer. Creates one line (and one circle for the head) per bone
 * and mutates attributes on each frame — no layout thrash, no canvas needed.
 */
class SVGRenderer {
  constructor(svgElement, options = {}) {
    if (!svgElement) throw new Error('SVGRenderer needs an <svg> element');
    this.svg = svgElement;
    this.skeleton = options.skeleton || defaultSkeleton;
    this.style = { ...SVG_STYLE, ...(options.style || {}) };
    this.nodes = {};
    this.group = document.createElementNS(SVG_NS, 'g');
    this.group.setAttribute('stroke-linecap', 'round');
    this.group.setAttribute('stroke-linejoin', 'round');
    this.group.setAttribute('fill', 'none');
    this.svg.appendChild(this.group);

    for (const name of this.skeleton.drawOrder) {
      const bone = this.skeleton.byName.get(name);
      if (!bone || bone.kind === 'root') continue;
      if (bone.radius) {
        const circle = document.createElementNS(SVG_NS, 'circle');
        circle.setAttribute('fill', this.style.headFill);
        circle.setAttribute('stroke', 'none');
        this.group.appendChild(circle);
        this.nodes[`${name}:head`] = circle;
      }
      const line = document.createElementNS(SVG_NS, 'line');
      line.setAttribute('stroke', bone.depth === 'far' ? this.style.farStroke : this.style.stroke);
      line.setAttribute('stroke-width', this.style.width || bone.width);
      this.group.appendChild(line);
      this.nodes[name] = line;
    }
  }

  draw(pose, options = {}) {
    const width = options.width || 240;
    const height = options.height || 240;
    const scale = options.scale ?? 1.8;
    const facing = options.facing === -1 ? -1 : 1;
    const root = pose.root || { x: 0, y: 0, rot: 0 };
    const alpha = clamp(options.alpha ?? 1);
    this.svg.setAttribute('viewBox', `0 0 ${width} ${height}`);
    this.group.setAttribute(
      'transform',
      `translate(${options.x ?? width / 2} ${options.y ?? height * 0.85}) scale(${facing * scale} ${scale}) translate(${root.x || 0} ${root.y || 0})`
    );
    this.group.setAttribute('opacity', alpha);

    const resolved = this.skeleton.resolve(pose);
    for (const name of this.skeleton.drawOrder) {
      const bone = resolved.bones[name];
      if (!bone || bone.kind === 'root') continue;
      const line = this.nodes[name];
      if (!line) continue;
      line.setAttribute('x1', bone.start.x.toFixed(2));
      line.setAttribute('y1', bone.start.y.toFixed(2));
      line.setAttribute('x2', bone.end.x.toFixed(2));
      line.setAttribute('y2', bone.end.y.toFixed(2));
      const circle = this.nodes[`${name}:head`];
      if (circle) {
        circle.setAttribute('cx', bone.end.x.toFixed(2));
        circle.setAttribute('cy', bone.end.y.toFixed(2));
        circle.setAttribute('r', bone.radius);
      }
    }
    return this;
  }
}

// ---- src/spritesheet.js ----------------------------------------------
// SPDX-License-Identifier: MIT
// Sprite sheet playback for baked stick-figure frames (grid atlas + player).
// The Combat/Movement/Physics repositories ship PNG atlases in this format;
// the Animation Engine can also bake them (see tools/bake-assets.mjs).

const ATLAS_FORMAT = 'stickfigure-atlas';
const ATLAS_VERSION = '1.0';

/**
 * @param {object} atlas
 * @param {string} atlas.image   image file next to the atlas JSON
 * @param {{width:number,height:number}} atlas.cell
 * @param {number} atlas.columns
 * @param {number} atlas.rows
 * @param {object} atlas.animations name -> { frames:[index], fps, loop, events:[{frame,name}] }
 */
class SpriteSheet {
  constructor(atlas) {
    if (!atlas || !atlas.animations) throw new Error('SpriteSheet needs an atlas with animations');
    this.atlas = atlas;
    this.imageSrc = atlas.image;
    this.cell = atlas.cell || { width: 96, height: 96 };
    this.columns = atlas.columns || 1;
    this.rows = atlas.rows || 1;
    this.animations = atlas.animations;
    this.image = null;
  }

  /** Browser helper: load the PNG and resolve when it is usable. */
  async load() {
    if (typeof Image === 'undefined') throw new Error('SpriteSheet.load() requires a browser Image');
    this.image = new Image();
    this.image.src = this.imageSrc;
    await this.image.decode?.();
    return this;
  }

  /** Cut-out rectangle for a frame index in the atlas grid. */
  frameRect(index) {
    const i = Math.max(0, Math.floor(index));
    const col = i % this.columns;
    const row = Math.floor(i / this.columns);
    return { x: col * this.cell.width, y: row * this.cell.height, width: this.cell.width, height: this.cell.height };
  }

  animation(name) {
    const anim = this.animations[name];
    if (!anim) throw new Error(`SpriteSheet: unknown animation "${name}"`);
    return { fps: 30, loop: 'loop', events: [], ...anim, name };
  }

  get names() {
    return Object.keys(this.animations);
  }
}

/**
 * Frame-accurate sprite animation player with events and blending-free
 * playback. Use `AnimationMixer` when skeletal crossfades are needed.
 */
class SpriteSheetPlayer extends Emitter {
  constructor(sheet, options = {}) {
    super();
    this.sheet = sheet;
    this.name = options.animation || sheet.names[0];
    this.animation = sheet.animation(this.name);
    this.time = 0;
    this.frameIndex = 0;
    this.playing = true;
    this.loop = options.loop || this.animation.loop;
    this.speed = options.speed ?? 1;
    this.finished = false;
    this.onFrame = options.onFrame || null;
  }

  play(name, options = {}) {
    if (!name) name = this.sheet.names[0];
    this.name = name;
    this.animation = this.sheet.animation(name);
    this.loop = options.loop || this.animation.loop;
    this.speed = options.speed ?? this.speed ?? 1;
    this.time = options.time || 0;
    this.frameIndex = 0;
    this.finished = false;
    this.playing = true;
    this.emit('play', { animation: name });
    return this;
  }

  get frameCount() {
    return this.animation.frames.length;
  }

  get frame() {
    return this.animation.frames[this.frameIndex] ?? 0;
  }

  get duration() {
    return this.frameCount / (this.animation.fps || 30);
  }

  update(dt) {
    if (!this.playing) return this.frame;
    const fps = (this.animation.fps || 30) * (this.speed || 1);
    this.time += dt;
    const total = this.frameCount;
    let index;
    if (this.loop === 'once') {
      index = Math.min(total - 1, Math.floor(this.time * fps));
      if (this.time >= total / fps) {
        index = total - 1;
        if (!this.finished) {
          this.finished = true;
          this.emit('finished', { animation: this.name });
        }
      }
    } else if (this.loop === 'pingpong') {
      const cycle = total * 2 - 2 || 1;
      const step = Math.floor(this.time * fps) % cycle;
      index = step < total ? step : cycle - step;
    } else {
      index = mod(Math.floor(this.time * fps), total);
    }
    if (index !== this.frameIndex) {
      const previous = this.frameIndex;
      this.frameIndex = index;
      const frame = this.frame;
      this.emit('frame', { animation: this.name, frame, index });
      if (this.onFrame) this.onFrame(frame, index, this);
      for (const ev of this.animation.events || []) {
        if (ev.frame > previous && ev.frame <= index) this.emit(ev.name, { ...ev, animation: this.name });
      }
    }
    return this.frame;
  }

  /** Draw the current frame. Anchor is the bottom-centre by default. */
  draw(ctx, options = {}) {
    const image = this.sheet.image;
    if (!image) return;
    const rect = this.sheet.frameRect(this.frame);
    const scale = options.scale ?? 1;
    const facing = options.facing === -1 ? -1 : 1;
    const w = rect.width * scale;
    const h = rect.height * scale;
    const x = options.x ?? 0;
    const y = options.y ?? 0;
    ctx.save();
    ctx.globalAlpha = clamp(options.alpha ?? 1);
    ctx.translate(x, y);
    ctx.scale(facing, 1);
    ctx.drawImage(image, rect.x, rect.y, rect.width, rect.height, -w / 2, -h, w, h);
    ctx.restore();
  }
}

/** Build a grid atlas description from frame names (used by the asset bakers). */
function createAtlas({ image, cell, columns, animations, meta = {} }) {
  const rows = Math.max(1, Math.ceil(Math.max(...Object.values(animations).map((a) => Math.max(...a.frames) + 1)) / columns));
  return {
    format: ATLAS_FORMAT,
    version: ATLAS_VERSION,
    image,
    cell,
    columns,
    rows,
    ...meta,
    animations,
  };
}

// ---- src/raster.js ---------------------------------------------------
// SPDX-License-Identifier: MIT
// Tiny software rasteriser. It draws a posed skeleton into an RGBA buffer so
// the asset bakers can produce real PNG sprite sheets without a browser, a GPU
// or any external dependency.

const RASTER_STYLE = {
  stroke: [242, 245, 249, 255],
  far: [125, 137, 155, 255],
  head: [242, 245, 249, 255],
  shadow: null,
};

function blend(data, index, color, coverage) {
  if (coverage <= 0) return;
  const a = clamp(coverage) * (color[3] === undefined ? 255 : color[3]) / 255;
  const dstA = data[index + 3] / 255;
  const outA = a + dstA * (1 - a);
  if (outA <= 0) return;
  for (let c = 0; c < 3; c += 1) {
    data[index + c] = (color[c] * a + data[index + c] * dstA * (1 - a)) / outA;
  }
  data[index + 3] = outA * 255;
}

function drawCircle(data, width, height, cx, cy, radius, color) {
  const minX = Math.max(0, Math.floor(cx - radius - 1));
  const maxX = Math.min(width - 1, Math.ceil(cx + radius + 1));
  const minY = Math.max(0, Math.floor(cy - radius - 1));
  const maxY = Math.min(height - 1, Math.ceil(cy + radius + 1));
  for (let y = minY; y <= maxY; y += 1) {
    for (let x = minX; x <= maxX; x += 1) {
      const d = Math.hypot(x + 0.5 - cx, y + 0.5 - cy);
      const coverage = clamp(radius + 0.5 - d);
      blend(data, (y * width + x) * 4, color, coverage);
    }
  }
}

function drawCapsule(data, width, height, x1, y1, x2, y2, radius, color) {
  const minX = Math.max(0, Math.floor(Math.min(x1, x2) - radius - 1));
  const maxX = Math.min(width - 1, Math.ceil(Math.max(x1, x2) + radius + 1));
  const minY = Math.max(0, Math.floor(Math.min(y1, y2) - radius - 1));
  const maxY = Math.min(height - 1, Math.ceil(Math.max(y1, y2) + radius + 1));
  const dx = x2 - x1;
  const dy = y2 - y1;
  const lenSq = dx * dx + dy * dy || 1e-6;
  for (let y = minY; y <= maxY; y += 1) {
    for (let x = minX; x <= maxX; x += 1) {
      const px = x + 0.5 - x1;
      const py = y + 0.5 - y1;
      const t = clamp((px * dx + py * dy) / lenSq);
      const d = Math.hypot(px - dx * t, py - dy * t);
      const coverage = clamp(radius + 0.5 - d);
      blend(data, (y * width + x) * 4, color, coverage);
    }
  }
}

/**
 * Rasterise one pose.
 * @returns {{ data: Uint8ClampedArray, width: number, height: number }}
 */
function renderPoseToRGBA(pose, options = {}) {
  const skeleton = options.skeleton || defaultSkeleton;
  const width = options.width || 128;
  const height = options.height || 128;
  const scale = options.scale ?? 1;
  const facing = options.facing === -1 ? -1 : 1;
  const originX = options.originX ?? width / 2;
  const originY = options.originY ?? height * 0.66;
  const style = { ...RASTER_STYLE, ...(options.style || {}) };
  const root = pose.root || { x: 0, y: 0, rot: 0 };
  const data = new Uint8ClampedArray(width * height * 4);

  const resolved = skeleton.resolve(pose);
  const toX = (x) => originX + facing * (x + (root.x || 0)) * scale;
  const toY = (y) => originY + (y + (root.y || 0)) * scale;

  if (style.shadow) {
    const groundY = toY(options.groundY ?? 42);
    for (let i = 0; i < 3; i += 1) {
      drawCapsule(data, width, height, toX(-16) - i, groundY + i * 0.4, toX(16) + i, groundY + i * 0.4, 2, [...style.shadow, 22]);
    }
  }

  for (const name of skeleton.drawOrder) {
    const bone = resolved.bones[name];
    if (!bone || bone.kind === 'root') continue;
    const far = bone.depth === 'far';
    const color = far ? style.far : style.stroke;
    const r = (bone.width * (far ? 0.94 : 1)) / 2;
    if (bone.radius) {
      drawCapsule(data, width, height, toX(bone.start.x), toY(bone.start.y), toX(bone.end.x), toY(bone.end.y), Math.max(1, bone.width / 2), color);
      drawCircle(data, width, height, toX(bone.end.x), toY(bone.end.y), bone.radius * scale, style.head);
      continue;
    }
    drawCapsule(data, width, height, toX(bone.start.x), toY(bone.start.y), toX(bone.end.x), toY(bone.end.y), r * scale, color);
  }

  return { data, width, height };
}

/** Copy an RGBA frame into a larger sheet buffer at pixel (dx, dy). */
function blit(target, frame, dx, dy) {
  const { data, width, height } = frame;
  for (let y = 0; y < height; y += 1) {
    for (let x = 0; x < width; x += 1) {
      const src = (y * width + x) * 4;
      const dst = ((dy + y) * target.width + dx + x) * 4;
      if (src + 3 >= data.length) continue;
      const a = data[src + 3] / 255;
      if (a <= 0) continue;
      for (let c = 0; c < 3; c += 1) {
        target.data[dst + c] = data[src + c] * a + target.data[dst + c] * (1 - a);
      }
      target.data[dst + 3] = Math.max(target.data[dst + 3], data[src + 3]);
    }
  }
  return target;
}

function createBuffer(width, height) {
  return { width, height, data: new Uint8ClampedArray(width * height * 4) };
}

// ---- src/io.js -------------------------------------------------------
// SPDX-License-Identifier: MIT
// JSON import/export, manifest validation and the searchable manifest index
// shared by every StickFigure repository.

const MANIFEST_FORMAT = 'stickfigure-manifest';
const MANIFEST_VERSION = '1.0';
const LICENSES = ['MIT', 'CC0-1.0', 'CC-BY-4.0', 'OFL-1.1', 'Apache-2.0'];

/**
 * Wrap a set of clips into one portable JSON document.
 * @param {AnimationClip[]} clips
 */
function exportClipBundle(clips, meta = {}) {
  return {
    format: 'stickfigure-clip-bundle',
    version: 1,
    ...meta,
    clips: clips.map((clip) => (clip instanceof AnimationClip ? clip.toJSON() : clip)),
  };
}

function importClipBundle(json) {
  const data = typeof json === 'string' ? JSON.parse(json) : json;
  if (data.format !== 'stickfigure-clip-bundle') throw new Error('Not a stickfigure clip bundle');
  return data.clips.map((clip) => AnimationClip.fromJSON({ ...clip, format: CLIP_FORMAT }));
}

async function loadClip(url, fetchImpl = globalThis.fetch) {
  const response = await fetchImpl(url);
  if (!response.ok) throw new Error(`Failed to load clip ${url}: HTTP ${response.status}`);
  return AnimationClip.fromJSON(await response.json());
}

async function loadManifest(url, fetchImpl = globalThis.fetch) {
  const response = await fetchImpl(url);
  if (!response.ok) throw new Error(`Failed to load manifest ${url}: HTTP ${response.status}`);
  return response.json();
}

/** Structural validation for a repository manifest. */
function validateManifest(manifest) {
  const errors = [];
  const warnings = [];
  if (!manifest || typeof manifest !== 'object') return { ok: false, errors: ['manifest is not an object'], warnings };
  if (manifest.format && manifest.format !== MANIFEST_FORMAT) errors.push(`unexpected manifest format "${manifest.format}"`);
  if (!manifest.repository) errors.push('missing repository block');
  if (!manifest.license) errors.push('missing license');
  if (!Array.isArray(manifest.animations)) errors.push('missing animations array');
  const seen = new Set();
  for (const [i, anim] of (manifest.animations || []).entries()) {
    const at = `animations[${i}]`;
    if (!anim.id) errors.push(`${at}: missing id`);
    else if (seen.has(anim.id)) errors.push(`${at}: duplicate id "${anim.id}"`);
    if (anim.id) seen.add(anim.id);
    if (!anim.name) errors.push(`${at}: missing name`);
    if (!anim.action) errors.push(`${at}: missing action category`);
    if (!(Number(anim.duration) > 0)) errors.push(`${at}: missing duration`);
    if (!anim.source) errors.push(`${at}: missing source`);
    if (!anim.license) warnings.push(`${at}: no license field`);
    else if (!LICENSES.includes(anim.license)) errors.push(`${at}: license "${anim.license}" is not in the verified list`);
    if (!Array.isArray(anim.formats) || anim.formats.length === 0) warnings.push(`${at}: no formats declared`);
    if (!anim.file && !anim.files?.json) errors.push(`${at}: missing file path`);
    if (anim.complexity !== undefined && (anim.complexity < 1 || anim.complexity > 5)) errors.push(`${at}: complexity must be 1..5`);
  }
  return { ok: errors.length === 0, errors, warnings };
}

/**
 * Search a manifest. Every field is optional; unknown values simply match
 * nothing, which makes the function safe to call straight from tooling.
 *
 * ```js
 * searchManifest(manifest, { text: 'punch', style: 'realistic', maxComplexity: 3 });
 * ```
 */
function searchManifest(manifest, query = {}) {
  const animations = Array.isArray(manifest) ? manifest : manifest.animations || [];
  const text = (query.text || query.q || '').toLowerCase().trim();
  return animations.filter((anim) => {
    if (query.id && anim.id !== query.id) return false;
    if (query.action && anim.action !== query.action) return false;
    if (query.style && anim.style !== query.style) return false;
    if (query.source && anim.source !== query.source) return false;
    if (query.license && anim.license !== query.license) return false;
    if (query.loop && anim.loop !== query.loop) return false;
    if (query.minComplexity && !(anim.complexity >= query.minComplexity)) return false;
    if (query.maxComplexity && anim.complexity !== undefined && !(anim.complexity <= query.maxComplexity)) return false;
    if (query.tag) {
      const tags = (anim.tags || []).map((t) => t.toLowerCase());
      if (!tags.includes(String(query.tag).toLowerCase())) return false;
    }
    if (query.format) {
      const formats = anim.formats || [];
      if (!formats.some((f) => f.toLowerCase() === String(query.format).toLowerCase())) return false;
    }
    if (text) {
      const haystack = [anim.id, anim.name, anim.description, ...(anim.tags || []), anim.action, anim.style]
        .filter(Boolean)
        .join(' ')
        .toLowerCase();
      if (!haystack.includes(text)) return false;
    }
    return true;
  });
}

/** Counts by action/style/license — used by the docs generators. */
function summarizeManifest(manifest) {
  const animations = Array.isArray(manifest) ? manifest : manifest.animations || [];
  const byAction = {};
  const byStyle = {};
  const byLicense = {};
  let totalDuration = 0;
  for (const anim of animations) {
    byAction[anim.action || 'uncategorized'] = (byAction[anim.action || 'uncategorized'] || 0) + 1;
    byStyle[anim.style || 'unspecified'] = (byStyle[anim.style || 'unspecified'] || 0) + 1;
    byLicense[anim.license || 'unset'] = (byLicense[anim.license || 'unset'] || 0) + 1;
    totalDuration += Number(anim.duration) || 0;
  }
  return {
    count: animations.length,
    totalDuration: Number(totalDuration.toFixed(2)),
    byAction,
    byStyle,
    byLicense,
    tags: [...new Set(animations.flatMap((a) => a.tags || []))].sort(),
  };
}

/** Validate every clip referenced by a manifest (clip JSON already loaded). */
function validateManifestClips(manifest, clipsById) {
  const results = [];
  for (const anim of manifest.animations || []) {
    const clip = clipsById[anim.id];
    if (!clip) {
      results.push({ id: anim.id, ok: false, errors: ['clip JSON missing'], warnings: [] });
      continue;
    }
    const check = validateClip(clip);
    if (Math.abs(Number(clip.duration) - Number(anim.duration)) > 0.02) {
      check.warnings.push(`duration mismatch: clip ${clip.duration}s vs manifest ${anim.duration}s`);
    }
    results.push({ id: anim.id, ...check });
  }
  return results;
}

// ---- src/version.js --------------------------------------------------
// SPDX-License-Identifier: MIT
// Version and format identifiers. Keep these in sync with package.json.

const ENGINE_NAME = 'StickFigure-Animation-Engine';
const VERSION = '1.0.0';
const SKELETON_ID = 'stick-humanoid';
const CLIP_FORMAT_ID = 'stickfigure-clip';
const MANIFEST_FORMAT_ID = 'stickfigure-manifest';
const ATLAS_FORMAT_ID = 'stickfigure-atlas';
const LICENSE = 'MIT';

function versionString() {
  return `${ENGINE_NAME} v${VERSION} (${SKELETON_ID})`;
}

global.StickFigureEngine = {
  ATLAS_FORMAT,
  ATLAS_FORMAT_ID,
  ATLAS_VERSION,
  AnimationClip,
  AnimationMixer,
  AnimationStateMachine,
  BASIC_POSE,
  CANVAS_STYLE,
  CLIP_FORMAT,
  CLIP_FORMAT_ID,
  CLIP_VERSION,
  CanvasRenderer,
  DEFAULT_EASE,
  DEG2RAD,
  EASINGS,
  ENGINE_NAME,
  Emitter,
  HUMANOID_SKELETON,
  LICENSE,
  LICENSES,
  LOOP_MODES,
  MANIFEST_FORMAT,
  MANIFEST_FORMAT_ID,
  MANIFEST_VERSION,
  MotionTrail,
  ProceduralLocomotion,
  RAD2DEG,
  RASTER_STYLE,
  SKELETON_ID,
  SVGRenderer,
  SVG_NS,
  SVG_STYLE,
  SecondaryMotion,
  Skeleton,
  Spring,
  SpriteSheet,
  SpriteSheetPlayer,
  TAU,
  V,
  VERSION,
  addPoses,
  blend,
  blendColor,
  blendLayerList,
  blendPoses,
  blit,
  buildAirPose,
  buildIdlePose,
  buildRunPose,
  buildWalkPose,
  catmullRom,
  clamp,
  clipFromPoses,
  clonePose,
  compare,
  createAtlas,
  createBuffer,
  createPose,
  createSkeleton,
  createStateMachine,
  damp,
  defaultSkeleton,
  defineClip,
  degToRad,
  drawCapsule,
  drawCircle,
  drawGround,
  ease,
  escapeAttr,
  evaluateCondition,
  exportClipBundle,
  importClipBundle,
  invLerp,
  legCycle,
  lerp,
  lerpAngle,
  loadClip,
  loadManifest,
  mixColor,
  mod,
  normalizeKeys,
  parseColor,
  performanceLikeTime,
  poseToSVG,
  proceduralPose,
  radToDeg,
  renderPoseToRGBA,
  restPose,
  rotateDeg,
  sampleKeys,
  sampleTracks,
  searchManifest,
  smoothstep,
  summarizeManifest,
  validateClip,
  validateManifest,
  validateManifestClips,
  versionString,
  withBase,
  wrapDeg,
};
})(window);
