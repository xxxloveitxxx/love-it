import React, {useEffect, useState} from "react";
import {AbsoluteFill, Sequence, continueRender, delayRender, useVideoConfig} from "remotion";
import type {ShortProps} from "./types";
import {loadTimelineFonts} from "./fonts";
import {HeadlineCard} from "./components/HeadlineCard";
import {Captions} from "./components/Captions";
import {TalkingHead} from "./components/TalkingHead";
import {NumberCard} from "./components/NumberCard";
import {GraphicTakeover} from "./components/GraphicTakeover";
import {MusicBed} from "./components/MusicBed";

export const Short: React.FC<ShortProps> = ({timeline}) => {
  const {fps} = useVideoConfig();
  const [handle] = useState(() => delayRender("Loading bundled fonts"));
  const [ready, setReady] = useState(false);

  useEffect(() => {
    if (!timeline) return;
    loadTimelineFonts(timeline)
      .then(() => {
        setReady(true);
        continueRender(handle);
      })
      .catch((err) => {
        // Surface a font problem instead of rendering with a fallback face.
        // eslint-disable-next-line no-console
        console.error(err);
        continueRender(handle);
      });
  }, [timeline, handle]);

  if (!timeline) {
    return (
      <AbsoluteFill style={{background: "#000", color: "#fff", fontSize: 48, padding: 80}}>
        No timeline.json passed. Run: npm run render -- --json ../timeline.json --out out.mp4
      </AbsoluteFill>
    );
  }

  return (
    <AbsoluteFill style={{background: "#000"}}>
      {ready
        ? timeline.segments
            .filter((seg) => seg.type === "talking_head")
            .map((seg) => (
              <Sequence
                key={seg.id}
                from={Math.round(seg.start * fps)}
                durationInFrames={Math.max(1, Math.round((seg.end - seg.start) * fps))}
              >
                <TalkingHead seg={seg} />
              </Sequence>
            ))
        : null}

      {ready
        ? timeline.captions.map((cue, i) => (
            <Sequence
              key={`cue-${i}`}
              from={Math.round(cue.start * fps)}
              durationInFrames={Math.max(1, Math.round((cue.end - cue.start) * fps))}
            >
              <Captions cue={cue} timeline={timeline} />
            </Sequence>
          ))
        : null}

      {/* Opaque takeovers sit above the captions, as in the ffmpeg pass. */}
      {ready
        ? timeline.segments
            .filter((seg) => seg.type === "graphic_takeover")
            .map((seg) => (
              <Sequence
                key={seg.id}
                from={Math.round(seg.start * fps)}
                durationInFrames={Math.max(1, Math.round((seg.end - seg.start) * fps))}
              >
                <GraphicTakeover seg={seg} />
              </Sequence>
            ))
        : null}

      {ready
        ? timeline.cards.map((card) => (
            <Sequence
              key={card.id}
              from={Math.round(card.start * fps)}
              durationInFrames={Math.max(1, Math.round((card.end - card.start) * fps))}
            >
              {card.kind === "hook" ? (
                <HeadlineCard card={card} timeline={timeline} />
              ) : (
                <NumberCard card={card} />
              )}
            </Sequence>
          ))
        : null}

      <MusicBed timeline={timeline} />
    </AbsoluteFill>
  );
};
