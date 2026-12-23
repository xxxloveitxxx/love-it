import React from "react";
import {OffthreadVideo, staticFile, useVideoConfig} from "remotion";
import type {GraphicTakeoverSegment} from "../types";

// ffmpeg crops a 669px square at x=205, y=96 from the 1080x1920 clip and
// scales it to 280px, then draws an 8px accent border. Match that frame.
const SIDE = 280;
const CROP = 669;
const SCALE = SIDE / CROP;

/** Top-right tight face crop of the active speaker; hidden when pip is null. */
export const PiP: React.FC<{seg: GraphicTakeoverSegment}> = ({seg}) => {
  const {fps} = useVideoConfig();
  const pip = seg.pip;
  if (!pip) return null;
  const startFrom = Math.max(0, Math.round((pip.clip_offset ?? 0) * fps));
  return (
    <div
      style={{
        position: "absolute",
        right: 40,
        top: 96,
        width: SIDE,
        height: SIDE,
        overflow: "hidden",
        border: "8px solid #FFD400",
        boxSizing: "border-box",
        background: "#000",
      }}
    >
      <OffthreadVideo
        src={staticFile(pip.clip)}
        startFrom={startFrom}
        muted
        style={{
          position: "absolute",
          left: -(1080 - CROP) / 2 * SCALE,
          top: -96 * SCALE,
          width: 1080 * SCALE,
          height: 1920 * SCALE,
        }}
      />
    </div>
  );
};
