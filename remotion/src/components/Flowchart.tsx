import React from "react";
import {useCurrentFrame, useVideoConfig} from "remotion";
import {ACCENT, CARD, EDGE, INK, clamp01, smoothstep, wrapText} from "../theme";
import {SceneHeader} from "./Gauge";

type Row = {at?: number; text?: string; icon?: string};
type Scene = {
  type?: string;
  kicker?: string;
  title?: string;
  steps?: Row[];
  nodes?: Row[];
  center?: string;
  center_icon?: string;
};

const Icon: React.FC<{name?: string; size: number; color: string}> = ({name, size, color}) => {
  const glyph: Record<string, string> = {
    arrow: "→",
    star: "★",
    chart: "▮",
    brain: "◉",
    moon: "☾",
    sun: "☀",
    battery: "▭",
    drop: "◍",
    bolt: "⚡",
    heart: "♥",
  };
  return (
    <div style={{fontSize: size, lineHeight: 1, color, fontFamily: "Inter", fontWeight: 700}}>
      {glyph[name || "star"] || "★"}
    </div>
  );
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
                {wrapText(row.text || "", 16).map((line, k) => (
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
    <div style={{position: "absolute", inset: 0, background: "#0A0A0B"}}>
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
                {row.text || ""}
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
