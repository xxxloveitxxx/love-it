import React from "react";
import {VOID} from "../theme";

/** The explainer plate: near-black, a warm glow and a faint dot grid. */
export const SceneBg: React.FC = () => (
  <div
    style={{
      position: "absolute",
      inset: 0,
      backgroundColor: VOID,
      backgroundImage:
        "radial-gradient(circle 780px at 540px 940px, rgba(255,212,0,0.13), rgba(255,212,0,0.065) 50%, rgba(255,212,0,0) 100%)," +
        "radial-gradient(rgba(255,255,255,0.047) 2px, transparent 2px)",
      backgroundSize: "auto, 96px 96px",
      backgroundPosition: "center, 0 0",
    }}
  />
);
