import {staticFile} from "remotion";
import {loadFont} from "@remotion/fonts";
import type {Timeline} from "./types";

type Face = {family: string; src: string; weight: string};

function faces(timeline: Timeline): Face[] {
  const out: Face[] = [
    {family: timeline.fonts.headline_sans.family, src: timeline.fonts.headline_sans.src, weight: "700"},
    {family: timeline.fonts.caption.family, src: timeline.fonts.caption.src, weight: "700"},
    {family: timeline.fonts.headline_hand.family, src: timeline.fonts.headline_hand.src, weight: "400"},
  ];
  const seen = new Set<string>();
  return out.filter((f) => {
    const key = `${f.family}:${f.weight}`;
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

/** Register the fonts vendored in the repo; never fetch a web font. */
export async function loadTimelineFonts(timeline: Timeline): Promise<void> {
  await Promise.all(
    faces(timeline).map((f) =>
      loadFont({family: f.family, url: staticFile(f.src), weight: f.weight}),
    ),
  );
  await document.fonts.ready;
}
