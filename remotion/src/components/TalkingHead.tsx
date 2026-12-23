import React from "react";
import {OffthreadVideo, staticFile, useCurrentFrame, useVideoConfig} from "remotion";
import type {TalkingHeadSegment} from "../types";
import {smoothstep} from "../theme";

function punchScale(seg: TalkingHeadSegment, abs: number): number {
  const p = seg.punch_in;
  if (!p) return 1;
  if (abs < p.start || abs > p.end) return 1;
  const ramp = 0.4;
  const inProg = smoothstep((abs - p.start) / ramp);
  const outProg = smoothstep((abs - (p.end - ramp)) / ramp);
  const amount = inProg * (1 - outProg);
  return 1 + (p.scale - 1) * amount;
}

/** Full-bleed talking-head clip; the face-following crop is already baked in. */
export const TalkingHead: React.FC<{seg: TalkingHeadSegment}> = ({seg}) => {
  const frame = useCurrentFrame();
  const {fps} = useVideoConfig();
  const abs = seg.start + frame / fps;
  const scale = punchScale(seg, abs);
  const box = seg.face?.box;
  const origin = box
    ? `${((box[0] + box[2] / 2) / 1080) * 100}% ${((box[1] + box[3] / 2) / 1920) * 100}%`
    : "50% 50%";
  const startFrom = Math.max(0, Math.round((seg.clip_offset ?? 0) * fps));

  return (
    <div
      style={{
        position: "absolute",
        inset: 0,
        overflow: "hidden",
        transform: `scale(${scale})`,
        transformOrigin: origin,
      }}
    >
      <OffthreadVideo
        src={staticFile(seg.clip)}
        startFrom={startFrom}
        muted
        style={{width: "100%", height: "100%", objectFit: "cover"}}
      />
    </div>
  );
};
