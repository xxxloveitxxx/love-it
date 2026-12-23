import React from "react";
import {useCurrentFrame, useVideoConfig} from "remotion";
import {motion} from "framer-motion";
import {ACCENT, CARD, INK, MUTED, clamp01, lerp, smoothstep, wrapPx, wrapText} from "../theme";

type Scene = {
  type?: string;
  shape?: string;
  kicker?: string;
  title?: string;
  from?: number;
  to?: number;
  max?: number;
  unit?: string;
  label?: string;
  hide_value?: boolean;
  title_lines?: string[];
};

const round = (v: number) => Math.round(v * 100) / 100;

export const SceneHeader: React.FC<{scene: Scene; t: number}> = ({scene, t}) => {
  const kicker = (scene.kicker || "").toUpperCase();
  const title = scene.title || "";
  const titleLines = Array.isArray(scene.title_lines)
    ? scene.title_lines
    : wrapPx(title, 76, 660);
  const kick = clamp01(t / 0.25);
  const body = clamp01((t - 0.1) / 0.35);
  const grow = smoothstep((t - 0.15) / 0.5);
  return (
    <div style={{position: "absolute", left: 72, top: 176, width: 660}}>
      {kicker ? (
        <div
          style={{
            fontFamily: "Inter",
            fontWeight: 700,
            fontSize: 30,
            letterSpacing: 5,
            color: ACCENT,
            opacity: kick,
            marginBottom: 12,
          }}
        >
          {kicker}
        </div>
      ) : null}
      <div
        style={{
          fontFamily: "Inter",
          fontWeight: 700,
          fontSize: 76,
          lineHeight: 1.08,
          color: INK,
          opacity: body,
        }}
      >
        {titleLines.map((line, i) => (
          <div key={i}>{line}</div>
        ))}
      </div>
      <div style={{marginTop: 22, height: 10, width: 132 * grow, background: ACCENT, borderRadius: 5}} />
    </div>
  );
};

function polar(cx: number, cy: number, r: number, deg: number): [number, number] {
  const a = (deg * Math.PI) / 180;
  return [cx + Math.cos(a) * r, cy + Math.sin(a) * r];
}

function arcPath(cx: number, cy: number, r: number, start: number, end: number): string {
  const [sx, sy] = polar(cx, cy, r, start);
  const [ex, ey] = polar(cx, cy, r, end);
  const large = end - start > 180 ? 1 : 0;
  return `M ${round(sx)} ${round(sy)} A ${r} ${r} 0 ${large} 1 ${round(ex)} ${round(ey)}`;
}

/** The explainer vessel: tank, battery or dial, with the value counting up. */
export const Gauge: React.FC<{scene: Scene; dur: number}> = ({scene, dur}) => {
  const frame = useCurrentFrame();
  const {fps} = useVideoConfig();
  const t = frame / fps;
  const shape = ["tank", "battery", "gauge"].includes(scene.shape || "tank")
    ? scene.shape || "tank"
    : "tank";
  const lo = scene.from ?? 0;
  const hi = scene.to ?? 100;
  const top = scene.max || Math.max(hi, 1);
  const value = lerp(lo, hi, smoothstep((t - 0.3) / Math.max(1, dur * 0.85)));
  const frac = top ? clamp01(value / top) : 0;
  const cx = 540;
  const box: [number, number, number, number] =
    shape === "tank" ? [310, 660, 770, 1500] : shape === "battery" ? [360, 740, 720, 1480] : [230, 680, 850, 1300];
  const cy = 990;
  const unit = scene.unit || "";
  const label = scene.label || "";
  const display = top >= 5 || Math.abs(value) >= 10 ? `${Math.round(value)}` : value.toFixed(1);

  return (
    <div style={{position: "absolute", inset: 0}}>
      <SceneHeader scene={scene} t={t} />
      <svg width={1080} height={1920} style={{position: "absolute", inset: 0}}>
        {shape === "gauge" ? (
          <>
            <path d={arcPath(cx, cy, 310, 135, 405)} stroke="#34343C" strokeWidth={46} fill="none" strokeLinecap="round" />
            {frac > 0.002 ? (
              <>
                <path
                  d={arcPath(cx, cy, 310, 135, 135 + 270 * frac)}
                  stroke={ACCENT}
                  strokeWidth={46}
                  fill="none"
                  strokeLinecap="round"
                />
                {[135, 135 + 270 * frac].map((ang, i) => {
                  const [x, y] = polar(cx, cy, 310, ang);
                  return <circle key={i} cx={x} cy={y} r={23} fill={ACCENT} />;
                })}
              </>
            ) : null}
            {[0, 1, 2, 3, 4].map((k) => {
              const a = 135 + (270 * k) / 4;
              const [x1, y1] = polar(cx, cy, 340, a);
              const [x2, y2] = polar(cx, cy, 362, a);
              return <line key={k} x1={x1} y1={y1} x2={x2} y2={y2} stroke={MUTED} strokeWidth={7} />;
            })}
          </>
        ) : null}
        {shape === "tank" ? (
          <>
            <rect x={box[0] - 26} y={box[1] - 26} width={box[2] - box[0] + 52} height={box[3] - box[1] + 52} rx={54} fill="#101012" opacity={0.82} />
            <rect
              x={box[0]}
              y={box[3] - (box[3] - box[1]) * frac}
              width={box[2] - box[0]}
              height={(box[3] - box[1]) * frac}
              rx={44}
              fill={ACCENT}
            />
            <rect x={box[0]} y={box[1]} width={box[2] - box[0]} height={box[3] - box[1]} rx={44} fill="none" stroke="#FFFFFF" strokeWidth={14} opacity={0.92} />
          </>
        ) : null}
        {shape === "battery" ? (
          <>
            <rect x={box[0] - 26} y={box[1] - 26} width={box[2] - box[0] + 52} height={box[3] - box[1] + 52} rx={54} fill="#101012" opacity={0.82} />
            <rect x={cx - 46} y={box[1] - 74} width={92} height={44} rx={16} fill="#FFFFFF" opacity={0.78} />
            {[0, 1, 2, 3, 4].map((i) => {
              const h = (box[3] - box[1]) / 5;
              const y2 = box[3] - i * h - 10;
              const y1 = box[3] - (i + 1) * h + 10;
              const on = clamp01(frac * 5 - i);
              return (
                <g key={i}>
                  <rect x={box[0] + 14} y={y1} width={box[2] - box[0] - 28} height={y2 - y1} rx={18} fill={ACCENT} opacity={0.16} />
                  {on > 0 ? (
                    <rect x={box[0] + 14} y={y2 - (y2 - y1) * on} width={box[2] - box[0] - 28} height={(y2 - y1) * on} rx={18} fill={ACCENT} />
                  ) : null}
                </g>
              );
            })}
            <rect x={box[0]} y={box[1]} width={box[2] - box[0]} height={box[3] - box[1]} rx={30} fill="none" stroke="#FFFFFF" strokeWidth={14} opacity={0.92} />
          </>
        ) : null}
      </svg>
      {!scene.hide_value ? (
        <motion.div
          animate={{scale: 1, opacity: 1}}
          initial={{scale: 0.96, opacity: 0}}
          transition={{duration: 0}}
          style={{
            position: "absolute",
            left: 0,
            right: 0,
            top: (shape === "gauge" ? 990 : 1080) - 95,
            height: 190,
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            gap: 12,
            fontFamily: "Inter",
            fontWeight: 700,
            color: INK,
          }}
        >
          <span style={{fontSize: 190, lineHeight: 1}}>{display}</span>
          {unit ? <span style={{fontSize: 64, alignSelf: "flex-end", marginBottom: 28}}>{unit}</span> : null}
        </motion.div>
      ) : null}
      {label ? (
        <div
          style={{
            position: "absolute",
            left: 130,
            right: 130,
            top: 1630,
            textAlign: "center",
            fontFamily: "Inter",
            fontWeight: 600,
            fontSize: 56,
            lineHeight: 1.12,
            color: INK,
          }}
        >
          {wrapText(label, 26).map((line, i) => (
            <div key={i}>{line}</div>
          ))}
        </div>
      ) : null}
    </div>
  );
};
