import React from "react";
import {OffthreadVideo, staticFile, useVideoConfig} from "remotion";
import type {GraphicTakeoverSegment} from "../types";

/** Top-right tight face crop of the active speaker; hidden when pip is null. */
export const PiP: React.FC<{seg: GraphicTakeoverSegment}> = ({seg}) => {
  const {fps} = useVideoConfig();
  const pip = seg.pip;
  if (!pip) return null;
  const box = pip.face?.box;
  const x = box ? ((box[0] + box[2] / 2) / 1080) * 100 : 50;
  const y = box ? ((box[1] + box[3] / 2) / 1920) * 100 : 35;
  const startFrom = Math.max(0, Math.round((pip.clip_offset ?? 0) * fps));
  return (
    <div
      style={{
        position: "absolute",
        right: 36,
        top: 110,
        width: 300,
        height: 380,
        borderRadius: 24,
        overflow: "hidden",
        border: "4px solid rgba(255,255,255,0.9)",
        boxShadow: "0 18px 40px rgba(0,0,0,0.55)",
        background: "#000",
      }}
    >
      <OffthreadVideo
        src={staticFile(pip.clip)}
        startFrom={startFrom}
        muted
        style={{
          width: "100%",
          height: "100%",
          objectFit: "cover",
          objectPosition: `${x}% ${y}%`,
          transform: "scale(1.35)",
        }}
      />
    </div>
  );
};
