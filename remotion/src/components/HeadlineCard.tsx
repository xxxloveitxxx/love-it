import React from "react";
import type {Card, Timeline} from "../types";
import {eqWord, headlineLayout, textShadow} from "../theme";

/**
 * The Phase-0 headline: a clean sans base with ONE handwritten, yellow word,
 * no filled box, tight tracking and a layered shadow. The rect already comes
 * from the Python placement guard, so it stays clear of the face.
 */
export const HeadlineCard: React.FC<{card: Card; timeline: Timeline}> = ({card, timeline}) => {
  const {size, lines} = headlineLayout(card);
  const [x, y, w, h] = card.rect;
  const sans = card.sans_font || timeline.fonts.headline_sans.family;
  const hand = card.hand_font || timeline.fonts.headline_hand.family;
  const color = card.color || "#FFFFFF";
  const emphasisColor = card.emphasis_color || "#FFE100";
  const handScale = card.hand_scale ?? 1.28;
  const fontScale = timeline.fonts.headline_sans.font_scale ?? 1;
  const rendered = Math.round(size * fontScale);
  const emphasis = card.emphasis_word || "";

  return (
    <div
      style={{
        position: "absolute",
        left: x,
        top: y,
        width: w,
        height: h,
        display: "flex",
        flexDirection: "column",
        alignItems: "center",
        justifyContent: "center",
        textAlign: "center",
        overflow: "visible",
        fontFamily: sans,
        fontWeight: 700,
        fontSize: rendered,
        lineHeight: 1.12,
        letterSpacing: card.tracking,
        color,
        WebkitTextStroke: `${card.shadow.outline ?? 1}px #000000`,
        paintOrder: "stroke fill",
        textShadow: textShadow(card.shadow),
      }}
    >
      {lines.map((line, li) => (
        <div key={li} style={{whiteSpace: "nowrap"}}>
          {line.split(" ").map((word, wi) => (
            <React.Fragment key={`${li}-${wi}`}>
              {wi > 0 ? " " : null}
              {emphasis && eqWord(word, emphasis) ? (
                <span
                  style={{
                    fontFamily: hand,
                    fontWeight: 400,
                    fontSize: Math.round(size * handScale * fontScale),
                    color: emphasisColor,
                    letterSpacing: 0,
                  }}
                >
                  {word}
                </span>
              ) : (
                word
              )}
            </React.Fragment>
          ))}
        </div>
      ))}
    </div>
  );
};
