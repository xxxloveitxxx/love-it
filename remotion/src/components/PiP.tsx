import React from "react";
import {OffthreadVideo, staticFile, useVideoConfig} from "remotion";
import type {Face, GraphicTakeoverSegment} from "../types";

const SIDE = 280;
const SOURCE_W = 1080;
const SOURCE_H = 1920;

type Crop = {x: number; y: number; size: number};

const clamp = (value: number, min: number, max: number) =>
  Math.min(max, Math.max(min, value));

/**
 * Crop around the tracked face in the rendered vertical clip.
 *
 * The old fixed crop (x=205, y=96) assumed a full-height portrait speaker.
 * When auto framing chose the "both" layout, the actual picture sat in the
 * middle band of the 1080x1920 canvas, so the PiP showed only hair/background.
 */
export const pipCropForFace = (face: Face | null | undefined): Crop => {
  const box = face?.box;
  if (!box || box.length !== 4) {
    // Safe fallback for clips without a usable face detection: the centre
    // of the video band in a landscape-in-portrait ("both") composition.
    const size = 560;
    return {x: (SOURCE_W - size) / 2, y: 610, size};
  }

  const [x, y, width, height] = box;
  if (![x, y, width, height].every(Number.isFinite) || width <= 0 || height <= 0) {
    const size = 560;
    return {x: (SOURCE_W - size) / 2, y: 610, size};
  }

  // Leave a little headroom and shoulder room without letting the crop grow
  // so wide that the speaker becomes a tiny thumbnail.
  const size = Math.min(
    SOURCE_W,
    SOURCE_H,
    Math.max(480, width * 1.25, height * 1.25),
  );
  const centerX = x + width / 2;
  const centerY = y + height / 2;
  return {
    x: clamp(centerX - size / 2, 0, SOURCE_W - size),
    y: clamp(centerY - size / 2, 0, SOURCE_H - size),
    size,
  };
};

/** Top-right crop focused on the tracked active speaker. */
export const PiP: React.FC<{seg: GraphicTakeoverSegment}> = ({seg}) => {
  const {fps} = useVideoConfig();
  const pip = seg.pip;
  if (!pip) return null;

  const startFrom = Math.max(0, Math.round((pip.clip_offset ?? 0) * fps));
  const crop = pipCropForFace(pip.face);
  const scale = SIDE / crop.size;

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
          left: -crop.x * scale,
          top: -crop.y * scale,
          width: SOURCE_W * scale,
          height: SOURCE_H * scale,
        }}
      />
    </div>
  );
};
