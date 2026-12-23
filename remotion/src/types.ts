export type Shadow = {
  depth: number;
  color?: string;
  outline?: number;
};

export type Face = {
  box: [number, number, number, number] | null;
  active_speaker: "host" | "guest";
};

export type PunchIn = {
  start: number;
  end: number;
  scale: number;
  ease: "inout" | "linear";
} | null;

export type TalkingHeadSegment = {
  id: string;
  start: number;
  end: number;
  type: "talking_head";
  clip: string;
  clip_offset?: number;
  face: Face;
  punch_in: PunchIn;
};

export type GraphicKind = "gauge" | "flowchart" | "stat" | "map3d" | "noir3d";

export type GraphicTakeoverSegment = {
  id: string;
  start: number;
  end: number;
  type: "graphic_takeover";
  graphic: GraphicKind;
  payload: Record<string, unknown>;
  pip: { clip: string; clip_offset?: number; face: Face } | null;
};

export type Segment = TalkingHeadSegment | GraphicTakeoverSegment;

export type CaptionWord = {
  text: string;
  highlight: boolean;
  start?: number;
  end?: number;
  stopword?: boolean;
};
export type CaptionCue = { start: number; end: number; words: CaptionWord[] };

export type Card = {
  id: string;
  start: number;
  end: number;
  text: string;
  kind: "hook" | "stat" | "callout";
  rect: [number, number, number, number];
  tracking: number;
  shadow: Shadow;
  transcript_fallback: boolean;
  emphasis_word?: string;
  placement?: "above_head" | "lower_third";
  sans_font?: string;
  hand_font?: string;
  size?: number;
  hand_scale?: number;
  color?: string;
  emphasis_color?: string;
};

export type FontSpec = {
  family: string;
  src: string;
  tracking?: number;
  size?: number;
  outline?: number;
  margin_v?: number;
  wrap_chars?: number;
  scale?: number;
  font_scale?: number;
  shadow?: Shadow;
};

export type ExplainerProfile = {
  requested: "auto" | "drawn" | "map3d" | "noir3d";
  recommended: "drawn" | "map3d" | "noir3d";
  treatment: "clean" | "cinematic" | "noir";
  rendered?: "drawn" | "map3d" | "noir3d";
  map_signals?: string[];
  noir_signals?: string[];
  reason?: string;
  fallback_reason?: string;
};

export type Timeline = {
  canvas: { w: number; h: number; fps: number; duration_s: number };
  explainer_profile?: ExplainerProfile;
  fonts: {
    headline_sans: FontSpec;
    headline_hand: FontSpec;
    caption: FontSpec;
  };
  audio: {
    voice: string;
    music: { src: string; gain_db: number | null; duck: boolean };
    sfx: boolean;
  };
  segments: Segment[];
  captions: CaptionCue[];
  cards: Card[];
  proofreader_log: unknown[];
};

export type ShortProps = { timeline: Timeline | null };
