import React from "react";
import {Composition} from "remotion";
import type {CalculateMetadataFunction} from "remotion";
import {Short} from "./Short";
import type {ShortProps} from "./types";

const calculateMetadata: CalculateMetadataFunction<ShortProps> = ({props}) => {
  const timeline = props.timeline;
  if (!timeline) {
    // Studio lists the composition before input props are applied.
    return {durationInFrames: 30, fps: 30, width: 1080, height: 1920};
  }
  const fps = Math.round(timeline.canvas.fps) || 30;
  return {
    durationInFrames: Math.max(1, Math.ceil(timeline.canvas.duration_s * fps)),
    fps,
    width: timeline.canvas.w,
    height: timeline.canvas.h,
  };
};

export const RemotionRoot: React.FC = () => {
  return (
    <Composition
      id="Short"
      component={Short}
      durationInFrames={30}
      fps={30}
      width={1080}
      height={1920}
      defaultProps={{timeline: null}}
      calculateMetadata={calculateMetadata}
    />
  );
};
