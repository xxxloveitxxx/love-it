import React from "react";
import {useCurrentFrame, useVideoConfig} from "remotion";
import type {CaptionCue, Timeline} from "../types";
import {textShadow, wrapLines} from "../theme";

const YELLOW = "#FFFF00";

/**
 * Word-by-word captions in the pop style: Inter Bold, uppercase, one yellow
 * word, tight tracking, thin outline for safety plus a soft shadow. The
 * yellow word follows the spoken word, exactly like words_to_ass.py.
 */
export const Captions: React.FC<{cue: CaptionCue; timeline: Timeline}> = ({cue, timeline}) => {
  const frame = useCurrentFrame();
  const {fps} = useVideoConfig();
  const abs = cue.start + frame / fps;
  const spec = timeline.fonts.caption;
  const size = spec.size ?? 80;
  const outline = spec.outline ?? 4;
  const marginV = spec.margin_v ?? 480;
  const wrapChars = spec.wrap_chars ?? 16;
  const texts = cue.words.map((w) => w.text);
  const lines = wrapLines(texts, wrapChars);

  const keyword = cue.words.findIndex((w) => w.highlight);
  let active = keyword >= 0 ? keyword : 0;
  for (let i = 0; i < cue.words.length; i += 1) {
    const w = cue.words[i];
    if (w.start != null && w.end != null && abs >= w.start && abs < w.end) {
      active = w.stopword ? (keyword >= 0 ? keyword : i) : i;
      break;
    }
  }

  const longest = Math.max(...lines.map((line) => line.join(" ").length));
  const usable = (timeline.canvas.w || 1080) - 120;
  const estimated = longest * size * 0.7;
  const fitted = estimated <= usable ? size : Math.max(24, Math.floor((size * usable) / estimated));
  // libass renders ASS FontSize at ~0.828 of a CSS pixel; match the baseline.
  const fontSize = Math.round(fitted * (spec.font_scale ?? 1));

  let index = 0;

  return (
    <div
      style={{
        position: "absolute",
        left: 0,
        right: 0,
        bottom: marginV,
        display: "flex",
        flexDirection: "column",
        alignItems: "center",
        textAlign: "center",
        fontFamily: spec.family,
        fontWeight: 700,
        fontSize,
        lineHeight: 1.15,
        letterSpacing: spec.tracking ?? -1,
        color: "#FFFFFF",
        WebkitTextStroke: `${outline}px #000000`,
        paintOrder: "stroke fill",
        textShadow: textShadow(spec.shadow),
        whiteSpace: "nowrap",
      } as React.CSSProperties}
    >
      {lines.map((line, li) => (
        <div key={li}>
          {line.map((text, wi) => {
            const current = index;
            index += 1;
            const highlight = current === active;
            return (
              <React.Fragment key={`${li}-${wi}`}>
                {wi > 0 ? " " : null}
                <span style={{color: highlight ? YELLOW : "#FFFFFF"}}>{text}</span>
              </React.Fragment>
            );
          })}
        </div>
      ))}
    </div>
  );
};
