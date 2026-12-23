import React from "react";
import {OffthreadVideo, staticFile, useVideoConfig} from "remotion";
import type {GraphicTakeoverSegment} from "../types";

// ffmpeg crops a 669px square at x=205, y=96 from the 1080x1920 clip and
// scales it to 280px, then draws an 8px accent border. Match that frame;
// a whiteboard can recenter the same crop on focus.
const SIDE = 280;
const CROP = 669;
const SCALE = SIDE / CROP;

/** Top-right tight face crop of the active speaker; hidden when pip is null. */
export const PiP: React.FC<{seg: GraphicTakeoverSegment; focus?: [number, number, number, number] | null}> = ({seg, focus}) => {
  const {fps} = useVideoConfig();
  const pip = seg.pip;
  if (!pip) return null;
  const startFrom = Math.max(0, Math.round((pip.clip_offset ?? 0) * fps));
  // A whiteboard asks for the active face; older scenes keep the fixed crop.
  const cx = focus ? focus[0] + focus[2] / 2 : 540;
  const cy = focus ? focus[1] + focus[3] / 2 : 96 + CROP / 2;
  const sx = Math.max(0, Math.min(1080 - CROP, cx - CROP / 2));
  const sy = Math.max(0, Math.min(1920 - CROP, cy - CROP / 2));
  const scale = SIDE / CROP;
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
          left: -sx * scale,
          top: -sy * scale,
          width: 1080 * scale,
          height: 1920 * scale,
        }}
      />
    </div>
  );
};
