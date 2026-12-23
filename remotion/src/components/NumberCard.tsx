import React from "react";
import type {Card} from "../types";
import {ACCENT} from "../theme";

function fitText(text: string, w: number, h: number, fill: number): number {
  const n = Math.max(1, text.length);
  return Math.max(18, Math.floor(Math.min(h * fill, (w * 0.88) / (0.55 * n))));
}

/** Lower-third number/callout card, anchored to the canvas rect from Python. */
export const NumberCard: React.FC<{card: Card}> = ({card}) => {
  const [x, y, w, h] = card.rect;
  if (card.kind === "callout") {
    const pad = Math.max(16, Math.floor(h / 5));
    const bar = Math.max(8, Math.floor(h / 8));
    return (
      <div style={{position: "absolute", left: x, top: y, width: w, height: h}}>
        <div style={{position: "absolute", inset: 0, background: "#101010", opacity: 0.9, borderRadius: 8}} />
        <div style={{position: "absolute", left: 0, top: 0, width: bar, height: h, background: "#FF3B30"}} />
        <div
          style={{
            position: "absolute",
            left: pad + bar,
            right: pad,
            top: 0,
            height: h,
            display: "flex",
            alignItems: "center",
            fontFamily: "Inter",
            fontWeight: 700,
            fontSize: fitText(card.text, w - 2 * pad, h, 0.56),
            color: "#FFFFFF",
          }}
        >
          {card.text}
        </div>
      </div>
    );
  }

  return (
    <div
      style={{
        position: "absolute",
        left: x,
        top: y,
        width: w,
        height: h,
        background: ACCENT,
        borderRadius: 10,
        display: "flex",
        alignItems: "center",
        justifyContent: "center",
        fontFamily: "Inter",
        fontWeight: 700,
        fontSize: fitText(card.text, w, h, 0.72),
        color: "#000000",
      }}
    >
      {card.text}
    </div>
  );
};
