import type {Card, Shadow} from "./types";

export const ACCENT = "#FFD400";
export const INK = "#FFFFFF";
export const MUTED = "#8A8A92";
export const CARD = "#151517";
export const EDGE = "#2C2C31";
export const VOID = "#0A0A0B";

export function clamp01(v: number): number {
  return Math.min(1, Math.max(0, v));
}

export function smoothstep(v: number): number {
  const x = clamp01(v);
  return x * x * (3 - 2 * x);
}

export function lerp(a: number, b: number, t: number): number {
  return a + (b - a) * t;
}

export function hexToRgba(hex: string, alpha: number): string {
  const m = /^#?([0-9a-fA-F]{6})$/.exec(hex || "");
  if (!m) return `rgba(0,0,0,${alpha})`;
  const n = parseInt(m[1], 16);
  return `rgba(${(n >> 16) & 255},${(n >> 8) & 255},${n & 255},${alpha})`;
}

/** The same greedy word-safe wrap as scripts/graphics_to_ass.py. */
export function wrapText(text: string, maxChars: number): string[] {
  const lines: string[] = [];
  let cur = "";
  for (const word of text.split(/\s+/).filter(Boolean)) {
    const trial = cur ? `${cur} ${word}` : word;
    if (cur && trial.length > maxChars) {
      lines.push(cur);
      cur = word;
    } else {
      cur = trial;
    }
  }
  if (cur) lines.push(cur);
  return lines.length ? lines : [""];
}

let measureCtx: CanvasRenderingContext2D | null = null;

/** Pixel width of a run in the bundled face, for ffmpeg-identical wraps. */
export function textWidth(text: string, size: number, weight = 700, family = "Inter"): number {
  if (typeof document === "undefined") return text.length * size * 0.55;
  if (!measureCtx) measureCtx = document.createElement("canvas").getContext("2d");
  if (!measureCtx) return text.length * size * 0.55;
  measureCtx.font = `${weight} ${size}px ${family}`;
  return measureCtx.measureText(text).width;
}

/** Word-safe wrap against a measured pixel width. */
export function wrapPx(text: string, size: number, maxWidth: number,
                       weight = 700, family = "Inter"): string[] {
  const lines: string[] = [];
  let cur = "";
  for (const word of String(text || "").split(/\s+/).filter(Boolean)) {
    const trial = cur ? `${cur} ${word}` : word;
    if (!cur || textWidth(trial, size, weight, family) <= maxWidth) {
      cur = trial;
    } else {
      lines.push(cur);
      cur = word;
    }
  }
  if (cur) lines.push(cur);
  return lines.length ? lines : [""];
}

/** Balanced two-line cut, matching caption_text.wrap_cut. */
export function wrapCut(texts: string[], maxChars: number): number | null {
  if (texts.join(" ").length <= maxChars || texts.length < 2) return null;
  let best: number | null = null;
  let bestCost = Infinity;
  for (let cut = 1; cut < texts.length; cut += 1) {
    const a = texts.slice(0, cut).join(" ");
    const b = texts.slice(cut).join(" ");
    const cost =
      Math.abs(a.length - b.length) +
      Math.max(0, Math.max(a.length, b.length) - maxChars) * 2;
    if (cost < bestCost) {
      best = cut;
      bestCost = cost;
    }
  }
  return best;
}

export function wrapLines(texts: string[], maxChars: number): string[][] {
  const cut = wrapCut(texts, maxChars);
  if (cut == null) return [texts];
  return [texts.slice(0, cut), texts.slice(cut)];
}

export type HeadlineLayout = {
  size: number;
  lines: string[];
};

/** Reproduce the ASS headline fit exactly: shrink until it wraps to 2 lines. */
export function headlineLayout(card: Card): HeadlineLayout {
  const width = card.rect[2];
  const pad = Math.max(24, Math.floor(width / 20));
  let size = card.size ?? 64;
  let lines = wrapText(card.text, Math.max(1, Math.floor((width - 2 * pad) / (0.55 * size))));
  while (size > 34) {
    lines = wrapText(card.text, Math.max(1, Math.floor((width - 2 * pad) / (0.55 * size))));
    if (lines.length <= 2) break;
    size -= 4;
  }
  return {size, lines};
}

/** Layered drop shadow that mirrors the ASS tight + soft shadow copies. */
export function textShadow(shadow: Shadow | undefined): string {
  const s = shadow ?? {depth: 2, color: "#000000", outline: 1};
  const color = s.color || "#000000";
  const layers: string[] = [];
  if (s.depth >= 1) layers.push(`0 3px 4px ${hexToRgba(color, 0.67)}`);
  if (s.depth >= 2) layers.push(`0 9px 18px ${hexToRgba(color, 0.53)}`);
  if ((s.outline ?? 0) > 0) layers.push(`0 0 ${s.outline}px ${color}`);
  return layers.join(", ") || "none";
}

export function eqWord(a: string, b: string): boolean {
  const norm = (s: string) => s.replace(/^[.,;:!?"'()]+|[.,;:!?"'()]+$/g, "").toLowerCase();
  return norm(a) === norm(b);
}
