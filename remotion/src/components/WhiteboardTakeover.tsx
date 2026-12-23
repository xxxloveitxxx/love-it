import React, {useId, useLayoutEffect, useRef, useState} from "react";
import {useCurrentFrame, useVideoConfig} from "remotion";
import type {GraphicTakeoverSegment, WhiteboardPayload, WhiteboardPath} from "../types";
import {clamp01, smoothstep, wrapPx} from "../theme";

const PAPER = "#F5F4EF";
const INK = "#1C1C1C";

type StrokeProps = {
  path: WhiteboardPath;
  abs: number;
  filterId: string;
  marker: boolean;
};

/** One felt-tip stroke, drawn with normalized dashoffset. */
const Stroke: React.FC<StrokeProps> = ({path, abs, filterId, marker}) => {
  const ref = useRef<SVGPathElement>(null);
  const [length, setLength] = useState(0);
  useLayoutEffect(() => {
    if (!ref.current) return;
    setLength(ref.current.getTotalLength());
  }, [path.d]);

  const p = clamp01((abs - Number(path.at)) / Math.max(0.2, Number(path.draw_dur ?? 0.6)));
  const nibPoint = length > 0 && p > 0 && p < 1
    ? ref.current?.getPointAtLength(p * length)
    : null;

  const stroke = path.stroke || INK;
  const width = path.width ?? 6;
  return (
    <g>
      <path
        ref={ref}
        d={path.d}
        pathLength={1}
        strokeDasharray="1"
        strokeDashoffset={1 - p}
        stroke={stroke}
        strokeWidth={width}
        strokeLinecap="round"
        strokeLinejoin="round"
        fill="none"
        opacity={p > 0 ? 1 : 0}
        filter={`url(#${filterId})`}
      />
      {path.label && path.label_x != null && path.label_y != null && path.label_at != null && abs >= path.label_at ? (
        <text
          x={path.label_x}
          y={path.label_y}
          fontFamily="Caveat"
          fontSize={34}
          fill={INK}
          opacity={clamp01((abs - path.label_at) / 0.3)}
        >
          {path.label}
        </text>
      ) : null}
      {marker && nibPoint ? (
        <MarkerNib x={nibPoint.x} y={nibPoint.y} />
      ) : null}
    </g>
  );
};

const MarkerNib: React.FC<{x: number; y: number}> = ({x, y}) => (
  <g transform={`translate(${x} ${y}) rotate(34)`} style={{pointerEvents: "none"}}>
    <path d="M 0 0 L 9 -27 L 26 -21 L 13 4 Z" fill="#1C1C1C" />
    <path d="M 9 -27 L 26 -21 L 33 -37 L 16 -43 Z" fill="#E8E2D6" stroke="#1C1C1C" strokeWidth="2" />
    <path d="M 0 0 L 4 -8 L 9 -6 L 5 3 Z" fill="#303030" />
  </g>
);

const Paper: React.FC = () => (
  <>
    <div style={{position: "absolute", inset: 0, backgroundColor: PAPER}} />
    <svg width="1080" height="1920" style={{position: "absolute", inset: 0, opacity: 0.06}}>
      <filter id="paper-grain">
        <feTurbulence type="fractalNoise" baseFrequency="0.85" numOctaves="3" stitchTiles="stitch" />
        <feColorMatrix type="saturate" values="0" />
      </filter>
      <rect width="1080" height="1920" filter="url(#paper-grain)" />
    </svg>
    <div
      style={{
        position: "absolute",
        inset: 0,
        background: "radial-gradient(ellipse at 50% 44%, rgba(255,255,255,0) 45%, rgba(70,55,35,0.13) 100%)",
      }}
    />
  </>
);

/** A framed paper panel; it never pans, so PiP and captions keep their room. */
export const WhiteboardTakeover: React.FC<{seg: GraphicTakeoverSegment}> = ({seg}) => {
  const frame = useCurrentFrame();
  const {fps} = useVideoConfig();
  const abs = seg.start + frame / fps;
  const scene = seg.payload as unknown as WhiteboardPayload;
  const filterId = `ink-${useId().replace(/[^a-zA-Z0-9_-]/g, "")}`;
  const paths = Array.isArray(scene.paths) ? scene.paths : [];
  const accents = Array.isArray(scene.accents) ? scene.accents : [];
  const cutouts = Array.isArray(scene.cutouts) ? scene.cutouts : [];
  const title = scene.title || "";
  const titleLines = Array.isArray(scene.title_lines)
    ? scene.title_lines
    : wrapPx(title, 68, 620, 400, "Caveat");

  return (
    <div style={{position: "absolute", inset: 0, overflow: "hidden"}}>
      <Paper />
      <svg width="0" height="0" style={{position: "absolute"}} aria-hidden="true">
        <defs>
          <filter id={filterId} x="-8%" y="-8%" width="116%" height="116%">
            <feTurbulence type="fractalNoise" baseFrequency="0.022" numOctaves="2" seed="4" result="noise" />
            <feDisplacementMap in="SourceGraphic" in2="noise" scale="1.15" xChannelSelector="R" yChannelSelector="G" />
          </filter>
        </defs>
      </svg>

      <div style={{position: "absolute", left: 72, top: 132, width: 680}}>
        {scene.kicker ? (
          <div
            style={{
              fontFamily: "Caveat",
              fontSize: 34,
              lineHeight: 1,
              letterSpacing: 2,
              color: "#57513F",
              textTransform: "uppercase",
              opacity: clamp01((abs - seg.start) / 0.35),
            }}
          >
            {scene.kicker}
          </div>
        ) : null}
        <div
          style={{
            marginTop: 8,
            fontFamily: "Caveat",
            fontWeight: 400,
            fontSize: 70,
            lineHeight: 0.98,
            color: INK,
            transform: "rotate(-0.5deg)",
            transformOrigin: "left top",
            opacity: smoothstep((abs - seg.start - 0.08) / 0.4),
          }}
        >
          {titleLines.map((line, i) => (
            <div key={i} style={{whiteSpace: "nowrap"}}>{line}</div>
          ))}
        </div>
      </div>

      <svg width="1080" height="1920" viewBox="0 0 1080 1920" style={{position: "absolute", inset: 0}}>
        {paths.map((path, i) => (
          <Stroke key={`p-${i}`} path={path} abs={abs} filterId={filterId} marker />
        ))}
        {accents.map((accent, i) => (
          <Stroke
            key={`a-${i}`}
            path={{d: accent.d, stroke: accent.color || "#2563EB", width: 9, at: accent.at, draw_dur: 0.42}}
            abs={abs}
            filterId={filterId}
            marker={false}
          />
        ))}
      </svg>

      {cutouts.map((cutout, i) => {
        const p = smoothstep((abs - Number(cutout.at)) / 0.28);
        if (p <= 0) return null;
        const [x, y, w, h] = cutout.rect;
        const size = Math.min(40, Math.max(22, h * 0.33));
        const lines = wrapPx(cutout.text, size, Math.max(80, w - 44), 700, "Inter");
        return (
          <div
            key={`c-${i}`}
            style={{
              position: "absolute",
              left: x,
              top: y,
              width: w,
              height: h,
              boxSizing: "border-box",
              padding: "10px 20px",
              display: "flex",
              flexDirection: "column",
              alignItems: "flex-start",
              justifyContent: "center",
              background: "#FFFDF6",
              border: "1px solid rgba(28,28,28,0.12)",
              borderRadius: 4,
              boxShadow: "0 10px 16px rgba(55,40,18,0.16), 0 2px 0 rgba(255,255,255,0.85) inset",
              color: INK,
              fontFamily: "Inter",
              fontWeight: 700,
              fontSize: size,
              lineHeight: 1.04,
              opacity: p,
              transform: `translateY(${(1 - p) * 22}px) rotate(${(i % 2 === 0 ? -0.45 : 0.35)}deg) scale(${0.97 + p * 0.03})`,
              transformOrigin: "left center",
            }}
          >
            {lines.map((line, k) => <div key={k}>{line}</div>)}
          </div>
        );
      })}
    </div>
  );
};
