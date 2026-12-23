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

export type GraphicKind = "gauge" | "flowchart" | "stat" | "whiteboard";

export type WhiteboardPath = {
  d: string;
  stroke?: string;
  width?: number;
  at: number;
  draw_dur?: number;
  label?: string;
  label_at?: number;
  label_x?: number;
  label_y?: number;
};

export type WhiteboardAccent = {d: string; color?: string; at: number};
export type WhiteboardCutout = {
  rect: [number, number, number, number];
  text: string;
  at: number;
};

export type WhiteboardPayload = {
  type: "whiteboard";
  kicker?: string;
  title?: string;
  title_lines?: string[];
  title_underline?: boolean;
  paths: WhiteboardPath[];
  accents?: WhiteboardAccent[];
  cutouts?: WhiteboardCutout[];
};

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

export type Timeline = {
  canvas: { w: number; h: number; fps: number; duration_s: number };
  fonts: {
    headline_sans: FontSpec;
    headline_hand: FontSpec;
    caption: FontSpec;
  };
  audio: {
    voice: string;
    music: { src: string; gain_db: number | null; duck: boolean };
    sfx: boolean;
    whiteboard_sfx?: boolean;
    whiteboard_music?: string | null;
  };
  segments: Segment[];
  captions: CaptionCue[];
  cards: Card[];
  proofreader_log: unknown[];
};

export type ShortProps = { timeline: Timeline | null };
