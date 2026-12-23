import React from "react";
import {Audio, Sequence, staticFile} from "remotion";
import type {Timeline, WhiteboardPayload} from "../types";

/** Marker/paper micro-SFX and a quiet pluck under each whiteboard beat. */
export const WhiteboardSound: React.FC<{timeline: Timeline}> = ({timeline}) => {
  const {audio, canvas, segments} = timeline;
  if (audio.whiteboard_sfx === false) return null;
  const whiteboards = segments.filter(
    (seg): seg is Extract<typeof seg, {type: "graphic_takeover"}> =>
      seg.type === "graphic_takeover" && seg.graphic === "whiteboard",
  );
  if (!whiteboards.length) return null;
  const fps = canvas.fps;
  const pluck = audio.whiteboard_music || "sfx/pluck.wav";

  return (
    <>
      {whiteboards.map((seg) => {
        const payload = seg.payload as unknown as WhiteboardPayload;
        const strokes = [...(payload.paths || []), ...(payload.accents || [])];
        return (
          <React.Fragment key={`wb-${seg.id}`}>
            <Sequence
              from={Math.max(0, Math.round(seg.start * fps))}
              durationInFrames={Math.max(1, Math.round((seg.end - seg.start) * fps))}
            >
              <Audio src={staticFile(pluck)} loop volume={0.09} />
            </Sequence>
            <Sequence
              from={Math.max(0, Math.round((seg.start + 0.04) * fps))}
              durationInFrames={Math.max(1, Math.round(fps * 0.35))}
            >
              <Audio src={staticFile("sfx/paper.wav")} volume={0.22} />
            </Sequence>
            {strokes.map((stroke, i) => (
              <Sequence
                key={`mark-${seg.id}-${i}`}
                from={Math.max(0, Math.round(Number(stroke.at) * fps))}
                durationInFrames={Math.max(1, Math.round(fps * 0.28))}
              >
                <Audio src={staticFile("sfx/marker.wav")} volume={0.3} />
              </Sequence>
            ))}
          </React.Fragment>
        );
      })}
    </>
  );
};
