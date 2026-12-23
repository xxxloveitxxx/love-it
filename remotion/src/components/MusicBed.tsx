import React from "react";
import {Audio, Sequence, staticFile} from "remotion";
import type {Timeline} from "../types";
import {WhiteboardSound} from "./WhiteboardSound";

function dbToVolume(db: number | null): number {
  if (db == null) return 0;
  return Math.pow(10, db / 20);
}

/** Voice plus a ducked bed and a whoosh on every takeover start. */
export const MusicBed: React.FC<{timeline: Timeline}> = ({timeline}) => {
  const {audio, canvas, segments} = timeline;
  const music = audio.music;
  const ducked = music.duck ? 0.35 : 1;
  const takeovers = segments.filter((s) => s.type === "graphic_takeover");

  return (
    <>
      <Audio src={staticFile(audio.voice)} />
      {music.src ? (
        <Audio
          src={staticFile(music.src)}
          loop
          volume={(f) => {
            const fade = Math.min(1, f / (canvas.fps * 1.5), (canvas.duration_s * canvas.fps - f) / (canvas.fps * 1.5));
            return dbToVolume(music.gain_db) * ducked * Math.max(0, fade);
          }}
        />
      ) : null}
      {audio.sfx
        ? takeovers.map((seg) => (
            <Sequence key={`sfx-${seg.id}`} from={Math.round(seg.start * canvas.fps)} durationInFrames={Math.round(canvas.fps * 0.5)}>
              <Audio src={staticFile("sfx/whoosh.wav")} volume={0.6} />
            </Sequence>
          ))
        : null}
      <WhiteboardSound timeline={timeline} />
    </>
  );
};
