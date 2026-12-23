import React from "react";
import {useCurrentFrame, useVideoConfig} from "remotion";
import {ACCENT, CARD, EDGE, INK, clamp01, smoothstep, wrapPx, wrapText} from "../theme";
import {SceneHeader} from "./Gauge";

type Row = {at?: number; text?: string; icon?: string; text_lines?: string[]};
type Scene = {
  type?: string;
  kicker?: string;
  title?: string;
  steps?: Row[];
  nodes?: Row[];
  center?: string;
  center_icon?: string;
  title_lines?: string[];
};

const Icon: React.FC<{name?: string; size: number; color: string}> = ({name, size, color}) => {
  const n = (name || "star").toLowerCase();
  const base = {
    viewBox: "0 0 100 100",
    width: size,
    height: size,
    fill: "none",
    stroke: color,
    strokeWidth: 8,
    strokeLinecap: "round" as const,
    strokeLinejoin: "round" as const,
  };
  switch (n) {
    case "sun":
      return (
        <svg {...base}>
          <circle cx="50" cy="50" r="17" />
          {[0, 45, 90, 135, 180, 225, 270, 315].map((a) => (
            <line key={a} x1={50 + Math.cos((a * Math.PI) / 180) * 28} y1={50 + Math.sin((a * Math.PI) / 180) * 28}
              x2={50 + Math.cos((a * Math.PI) / 180) * 40} y2={50 + Math.sin((a * Math.PI) / 180) * 40} />
          ))}
        </svg>
      );
    case "moon":
      return <svg {...base}><path d="M64 16a36 36 0 1 0 0 68 38 38 0 0 1 0-68z" /></svg>;
    case "bolt":
      return <svg {...base}><polygon points="58,8 26,54 46,54 40,92 74,42 54,42" fill="none" stroke={color} strokeWidth={9} /></svg>;
    case "battery":
      return (
        <svg {...base}>
          <rect x="22" y="24" width="50" height="62" rx="6" />
          <rect x="40" y="12" width="14" height="12" rx="3" fill={color} />
          <rect x="28" y="46" width="38" height="34" rx="3" fill={color} stroke="none" />
        </svg>
      );
    case "flame":
      return <svg {...base}><path d="M50 8c14 20 24 28 24 45a24 24 0 0 1-48 0c0-12 7-20 13-28 3 8 6 10 11 12-2-10 0-20 0-29z" fill={color} stroke={color} /></svg>;
    case "drop":
      return <svg {...base}><path d="M50 8c12 20 26 34 26 50a26 26 0 0 1-52 0c0-16 14-30 26-50z" fill={color} stroke={color} /></svg>;
    case "heart":
      return <svg {...base}><path d="M50 86 20 58a20 20 0 0 1 28-28l2 3 2-3a20 20 0 0 1 28 28z" fill={color} stroke={color} /></svg>;
    case "brain":
      return (
        <svg {...base}>
          <path d="M50 20v60" />
          <path d="M50 24c-4-10-20-10-22 0-10 2-12 16-4 22-6 10 4 22 14 18 4 6 12 4 12-2" />
          <path d="M50 24c4-10 20-10 22 0 10 2 12 16 4 22 6 10-4 22-14 18-4 6-12 4-12-2" />
        </svg>
      );
    case "check":
      return <svg {...base}><polyline points="20,52 42,74 82,28" /></svg>;
    case "cross":
      return <svg {...base}><line x1="28" y1="28" x2="72" y2="72" /><line x1="72" y1="28" x2="28" y2="72" /></svg>;
    case "dumbbell":
      return (
        <svg {...base}>
          <line x1="32" y1="50" x2="68" y2="50" />
          <rect x="16" y="34" width="12" height="32" rx="3" fill={color} stroke="none" />
          <rect x="72" y="34" width="12" height="32" rx="3" fill={color} stroke="none" />
        </svg>
      );
    case "chart":
      return <svg {...base}><rect x="18" y="56" width="14" height="26" fill={color} stroke="none" /><rect x="43" y="36" width="14" height="46" fill={color} stroke="none" /><rect x="68" y="20" width="14" height="62" fill={color} stroke="none" /></svg>;
    case "calendar":
      return (
        <svg {...base}>
          <rect x="16" y="22" width="68" height="66" rx="8" />
          <line x1="16" y1="42" x2="84" y2="42" />
          <line x1="34" y1="12" x2="34" y2="31" />
          <line x1="66" y1="12" x2="66" y2="31" />
          <line x1="34" y1="57" x2="34" y2="58" />
          <line x1="50" y1="57" x2="50" y2="58" />
          <line x1="66" y1="57" x2="66" y2="58" />
          <line x1="34" y1="73" x2="34" y2="74" />
          <line x1="50" y1="73" x2="50" y2="74" />
          <line x1="66" y1="73" x2="66" y2="74" />
        </svg>
      );
    case "clock":
      return <svg {...base}><circle cx="50" cy="50" r="36" /><line x1="50" y1="50" x2="50" y2="28" /><line x1="50" y1="50" x2="66" y2="58" /></svg>;
    case "coffee":
      return <svg {...base}><path d="M24 36h44v26a16 16 0 0 1-16 16H40a16 16 0 0 1-16-16z" /><path d="M68 42h8a10 10 0 0 1 0 20h-8" /></svg>;
    case "bed":
      return <svg {...base}><path d="M16 70V34m0 22h68v14" /><rect x="26" y="42" width="26" height="14" rx="4" fill={color} stroke="none" /></svg>;
    case "phone":
      return <svg {...base}><rect x="30" y="12" width="40" height="76" rx="8" /><line x1="44" y1="78" x2="56" y2="78" /></svg>;
    case "eye":
      return <svg {...base}><path d="M10 50c12-18 26-26 40-26s28 8 40 26c-12 18-26 26-40 26S22 68 10 50z" /><circle cx="50" cy="50" r="10" fill={color} stroke="none" /></svg>;
    case "person":
      return <svg {...base}><circle cx="50" cy="32" r="16" /><path d="M18 86c0-18 14-30 32-30s32 12 32 30" /></svg>;
    case "zzz":
      return <svg {...base}><path d="M20 28h22L20 52h24" /><path d="M54 10h18l-18 20h20" /></svg>;
    case "weight":
      return <svg {...base}><rect x="18" y="58" width="64" height="18" rx="6" /><path d="M38 58V42a12 12 0 0 1 24 0v16" /></svg>;
    case "stomach":
      return <svg {...base}><path d="M38 24c10 0 14 8 14 18 0 18 14 18 18 30 2 10-8 16-20 12-14-4-22-16-22-30 0-16 2-30 10-30z" /></svg>;
    case "wave":
      return <svg {...base}><path d="M10 54c10-14 18-14 26 0s16 14 26 0 14-14 24 0" /></svg>;
    case "arrow":
      return <svg {...base}><line x1="18" y1="50" x2="78" y2="50" /><polyline points="58,30 78,50 58,70" /></svg>;
    default:
      return <svg {...base}><polygon points="50,10 61,38 91,38 67,56 76,86 50,68 24,86 33,56 9,38 39,38" fill={color} stroke={color} /></svg>;
  }
};

/** Nodes/edges drawn from the payload; a flow chain or a branching tree. */
export const Flowchart: React.FC<{scene: Scene; spanStart: number; dur: number}> = ({scene, spanStart, dur}) => {
  const frame = useCurrentFrame();
  const {fps} = useVideoConfig();
  const t = frame / fps;
  const isTree = (scene.type || "") === "tree";
  const rows = (isTree ? scene.nodes : scene.steps) || [];

  const localOf = (row: Row, i: number) => {
    const at = Number(row.at ?? 0);
    if (at > 0) return t - (at - spanStart);
    return t - (0.15 + i * 0.35);
  };

  if (isTree) {
    const center = scene.center || "";
    const pop = smoothstep((t - 0.1) / 0.45);
    const ys = rows.map((_, i) => (rows.length === 1 ? 900 : 790 + (i * 660) / Math.max(1, rows.length - 1)));
    return (
      <div style={{position: "absolute", inset: 0, background: "#0A0A0B"}}>
        <SceneHeader scene={scene} t={t} />
        <div
          style={{
            position: "absolute",
            left: 540 - Math.min(310, Math.max(150, center.length * 22 + 95)),
            top: 560 - 38,
            width: Math.min(620, Math.max(300, center.length * 44 + 190)),
            height: 76,
            transform: `scale(${pop})`,
            borderRadius: 38,
            border: `4px solid ${ACCENT}`,
            background: CARD,
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            gap: 16,
            fontFamily: "Inter",
            fontWeight: 700,
            fontSize: 48,
            color: INK,
          }}
        >
          <Icon name={scene.center_icon || "brain"} size={44} color={ACCENT} />
          {center}
        </div>
        {rows.map((row, i) => {
          const local = localOf(row, i);
          const draw = smoothstep((local - 0.05) / 0.45);
          if (draw <= 0) return null;
          const left = i % 2 === 0;
          const nx = left ? 268 : 1080 - 268;
          const ny = ys[i];
          const ex = nx + (left ? 118 : -118);
          return (
            <React.Fragment key={i}>
              <svg width={1080} height={1920} style={{position: "absolute", inset: 0}}>
                <line x1={540} y1={ny} x2={540 + (ex - 540) * draw} y2={ny} stroke={ACCENT} strokeWidth={9} opacity={0.8} />
              </svg>
              <div
                style={{
                  position: "absolute",
                  left: nx - 92,
                  top: ny - 92,
                  width: 184,
                  height: 184,
                  borderRadius: "50%",
                  border: `10px solid ${ACCENT}`,
                  background: CARD,
                  display: "flex",
                  alignItems: "center",
                  justifyContent: "center",
                }}
              >
                <Icon name={row.icon} size={76} color={ACCENT} />
              </div>
              <div
                style={{
                  position: "absolute",
                  left: nx - 200,
                  top: ny + 105,
                  width: 400,
                  textAlign: "center",
                  fontFamily: "Inter",
                  fontWeight: 600,
                  fontSize: 46,
                  color: INK,
                }}
              >
                {(row.text_lines || wrapText(row.text || "", 16)).map((line, k) => (
                  <div key={k}>{line}</div>
                ))}
              </div>
            </React.Fragment>
          );
        })}
      </div>
    );
  }

  const top = 620;
  const gap = 86;
  const hgt = 220;
  return (
    <div style={{position: "absolute", inset: 0}}>
      <SceneHeader scene={scene} t={t} />
      {rows.map((row, i) => {
        const local = localOf(row, i);
        const pop = smoothstep((local - 0.05) / 0.5);
        if (pop <= 0) return null;
        const y = top + i * (hgt + gap);
        const slide = (1 - clamp01(pop)) * 70;
        return (
          <React.Fragment key={i}>
            <div
              style={{
                position: "absolute",
                left: 110 + slide,
                top: y,
                width: 860,
                height: hgt,
                borderRadius: 40,
                border: `3px solid ${EDGE}`,
                background: CARD,
                transform: `scale(${0.96 + 0.04 * pop})`,
                transformOrigin: "left center",
              }}
            >
              <div style={{position: "absolute", left: 0, top: 0, width: 10, height: hgt, background: ACCENT, borderRadius: 5}} />
              <div style={{position: "absolute", left: 78, top: hgt / 2 - 48, width: 130}}>
                <Icon name={row.icon} size={96} color={ACCENT} />
              </div>
              <div
                style={{
                  position: "absolute",
                  left: 210,
                  top: 0,
                  width: 620,
                  height: hgt,
                  display: "flex",
                  alignItems: "center",
                  fontFamily: "Inter",
                  fontWeight: 600,
                  fontSize: 50,
                  lineHeight: 1.1,
                  color: INK,
                }}
              >
                <div>
                  {(row.text_lines || wrapPx(row.text || "", 50, 620)).map((line, k) => (
                    <div key={k}>{line}</div>
                  ))}
                </div>
              </div>
            </div>
            {i < rows.length - 1 ? (
              <svg width={1080} height={1920} style={{position: "absolute", inset: 0}}>
                <line x1={540} y1={y + hgt + 12} x2={540} y2={y + hgt + gap - 20} stroke={ACCENT} strokeWidth={8} opacity={0.75} />
                <polygon
                  points={`524,${y + hgt + gap - 34} 556,${y + hgt + gap - 34} 540,${y + hgt + gap - 8}`}
                  fill={ACCENT}
                  opacity={0.86}
                />
              </svg>
            ) : null}
          </React.Fragment>
        );
      })}
    </div>
  );
};
