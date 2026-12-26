import React from "react";
import {useCurrentFrame, useVideoConfig} from "remotion";
import type {GraphicTakeoverSegment} from "../types";
import {Gauge} from "./Gauge";
import {Flowchart} from "./Flowchart";
import {PiP} from "./PiP";
import {ACCENT, INK, clamp01, smoothstep, wrapPx} from "../theme";
import {SceneBg} from "./SceneBg";
import {ThreeExplainer} from "./ThreeExplainer";

const StatBars: React.FC<{scene: Record<string, any>; spanStart: number; dur: number}> = ({scene, spanStart}) => {
  const frame = useCurrentFrame();
  const {fps} = useVideoConfig();
  const t = frame / fps;
  const items = (scene.items as any[]) || [];
  const maxv = Math.max(1, ...items.map((i) => Number(i.max || 0)), ...items.map((i) => Number(i.value || 0)));
  return (
    <div style={{position: "absolute", inset: 0, background: "#0A0A0B"}}>
      {items.map((item, i) => {
        const at = Number(item.at || 0);
        const local = at > 0 ? t - (at - spanStart) : t - (0.1 + i * 0.3);
        const grow = smoothstep((local - 0.05) / 0.6);
        if (grow <= 0) return null;
        const y = 700 + i * 250;
        const val = Number(item.value || 0);
        const frac = clamp01(val / maxv) * grow;
        return (
          <div key={i} style={{position: "absolute", left: 110, right: 110, top: y}}>
            <div style={{fontFamily: "Inter", fontWeight: 700, fontSize: 46, color: INK, letterSpacing: 1}}>
              {String(item.text || "").toUpperCase()}
            </div>
            <div style={{position: "absolute", left: 0, right: 0, top: 74, height: 64, borderRadius: 32, background: "#1B1B1F"}}>
              <div style={{position: "absolute", left: 0, top: 0, height: 64, width: `${frac * 100}%`, borderRadius: 32, background: ACCENT}} />
            </div>
            <div style={{position: "absolute", right: 0, top: 0, fontFamily: "Inter", fontWeight: 700, fontSize: 56, color: INK}}>
              {Math.round(val * grow)}
            </div>
          </div>
        );
      })}
      <div
        style={{
          position: "absolute",
          left: 72,
          top: 176,
          fontFamily: "Inter",
          fontWeight: 700,
          fontSize: 76,
          color: INK,
          width: 700,
        }}
      >
        {(Array.isArray(scene.title_lines) ? scene.title_lines : wrapPx(scene.title || "", 76, 660)).map((line, i) => (
          <div key={i}>{line}</div>
        ))}
        <div style={{marginTop: 22, height: 10, width: 132, background: ACCENT, borderRadius: 5}} />
      </div>
      <div style={{position: "absolute", left: 72, top: 132, fontFamily: "Inter", fontWeight: 700, fontSize: 30, letterSpacing: 5, color: ACCENT}}>
        {String(scene.kicker || "").toUpperCase()}
      </div>
    </div>
  );
};

/** A full-frame graphic scene; the talker survives as a top-right PiP. */
export const GraphicTakeover: React.FC<{seg: GraphicTakeoverSegment}> = ({seg}) => {
  const dur = seg.end - seg.start;
  const scene = seg.payload as Record<string, any>;
  return (
    <div style={{position: "absolute", inset: 0}}>
      {seg.graphic === "map3d" || seg.graphic === "noir3d" ? (
        <ThreeExplainer
          mode={seg.graphic}
          scene={scene}
          spanStart={seg.start}
          spanDuration={dur}
          treatment={String(scene.treatment || (seg.graphic === "noir3d" ? "noir" : "cinematic")) as "clean" | "cinematic" | "noir"}
        />
      ) : (
        <>
          <SceneBg />
          {seg.graphic === "gauge" ? <Gauge scene={scene} dur={dur} /> : null}
          {seg.graphic === "flowchart" ? <Flowchart scene={scene} spanStart={seg.start} dur={dur} /> : null}
          {seg.graphic === "stat" ? <StatBars scene={scene} spanStart={seg.start} dur={dur} /> : null}
        </>
      )}
      <PiP seg={seg} />
    </div>
  );
};
