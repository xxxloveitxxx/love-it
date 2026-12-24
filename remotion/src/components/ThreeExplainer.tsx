import React, {useLayoutEffect, useRef} from "react";
import {cancelRender, continueRender, delayRender, useCurrentFrame, useVideoConfig} from "remotion";
import * as THREE from "three";
import {makeConceptScene} from "./ConceptThreeScenes";

type SceneMode = "map3d" | "noir3d";
type SceneProps = {
  mode: SceneMode;
  scene: Record<string, any>;
  treatment?: "clean" | "cinematic" | "noir";
  spanStart?: number;
};
type SceneBundle = {scene: any; camera: any; update: (time: number, progress?: number, clipTime?: number) => void};

const clamp01 = (v: number) => Math.max(0, Math.min(1, v));
const colorAt = (height: number, dark: boolean) => {
  if (dark) {
    if (height < 0.25) return new THREE.Color("#152a39");
    if (height < 0.85) return new THREE.Color("#31535b");
    if (height < 1.35) return new THREE.Color("#69736a");
    return new THREE.Color("#a39b83");
  }
  if (height < 0.25) return new THREE.Color("#9a9a70");
  if (height < 0.85) return new THREE.Color("#7f9b70");
  if (height < 1.35) return new THREE.Color("#66896a");
  return new THREE.Color("#a9a087");
};

function makeMapScene(width: number, height: number, treatment: string): SceneBundle {
  const noir = treatment === "noir";
  const scene = new THREE.Scene();
  scene.background = new THREE.Color(noir ? "#07111f" : "#063442");
  scene.fog = new THREE.FogExp2(noir ? "#07111f" : "#0a3d4c", 0.022);
  const camera = new THREE.PerspectiveCamera(36, width / height, 0.1, 120);
  camera.position.set(0, 18, 21);
  camera.lookAt(0, 0, 0);
  scene.add(new THREE.HemisphereLight(noir ? "#a7bbcf" : "#c7e7eb", "#102a2e", noir ? 1.15 : 1.45));
  const sun = new THREE.DirectionalLight(noir ? "#ffc58a" : "#fff1ca", noir ? 2.0 : 2.5);
  sun.position.set(-9, 17, 7);
  scene.add(sun);
  const rim = new THREE.PointLight(noir ? "#ff573e" : "#18c8cf", noir ? 52 : 36, 35);
  rim.position.set(7, 5, -8);
  scene.add(rim);

  const ocean = new THREE.Mesh(
    new THREE.PlaneGeometry(80, 80),
    new THREE.MeshStandardMaterial({color: noir ? "#092435" : "#0b5060", roughness: 0.92, metalness: 0.04}),
  );
  ocean.rotation.x = -Math.PI / 2;
  ocean.position.y = -0.46;
  scene.add(ocean);
  const grid = new THREE.GridHelper(44, 44, noir ? "#234050" : "#2b8190", noir ? "#173342" : "#1b6574");
  grid.position.y = -0.42;
  (Array.isArray(grid.material) ? grid.material : [grid.material]).forEach((m: any) => {
    m.transparent = true; m.opacity = noir ? 0.28 : 0.24;
  });
  scene.add(grid);

  // Procedural raised-relief island; the shape is illustrative, not geospatial.
  const sx = 64, sz = 92, worldW = 9.2, worldD = 14.4;
  const positions: number[] = [], colors: number[] = [], indices: number[] = [];
  const heightAt = (x: number, z: number) => {
    const r = Math.sqrt((x / 4.35) ** 2 + (z / 6.75) ** 2);
    const shore = Math.max(0, 1 - r);
    const ridge = 0.5 + 0.5 * Math.sin(x * 1.15 + z * 0.56) * Math.cos(z * 0.83 - x * 0.4);
    return r > 1.06 ? -0.5 : 0.06 + shore * (0.48 + ridge * 0.64) +
      Math.max(0, 1 - Math.sqrt((x / 1.7) ** 2 + ((z + 0.3) / 2.6) ** 2)) * 0.5;
  };
  for (let j = 0; j <= sz; j += 1) {
    for (let i = 0; i <= sx; i += 1) {
      const x = (i / sx - 0.5) * worldW;
      const z = (j / sz - 0.5) * worldD;
      const h = heightAt(x, z);
      positions.push(x, h, z);
      const c = colorAt(h, noir);
      colors.push(c.r, c.g, c.b);
    }
  }
  for (let j = 0; j < sz; j += 1) {
    for (let i = 0; i < sx; i += 1) {
      const a = j * (sx + 1) + i, b = a + 1, c = a + sx + 1, d = c + 1;
      const cx = (i / sx - 0.5) * worldW + worldW / sx / 2;
      const cz = (j / sz - 0.5) * worldD + worldD / sz / 2;
      if (Math.sqrt((cx / 4.35) ** 2 + (cz / 6.75) ** 2) < 1.04) {
        indices.push(a, c, b, b, c, d);
      }
    }
  }
  const terrainGeometry = new THREE.BufferGeometry();
  terrainGeometry.setAttribute("position", new THREE.Float32BufferAttribute(positions, 3));
  terrainGeometry.setAttribute("color", new THREE.Float32BufferAttribute(colors, 3));
  terrainGeometry.setIndex(indices);
  terrainGeometry.computeVertexNormals();
  scene.add(new THREE.Mesh(terrainGeometry, new THREE.MeshStandardMaterial({
    vertexColors: true, roughness: 0.95, metalness: 0.02, side: THREE.DoubleSide,
  })));

  const coastPoints: any[] = [];
  for (let i = 0; i <= 160; i += 1) {
    const a = (i / 160) * Math.PI * 2;
    coastPoints.push(new THREE.Vector3(Math.cos(a) * 4.2, -0.24, Math.sin(a) * 6.52));
  }
  const coastCurve = new THREE.CatmullRomCurve3(coastPoints);
  scene.add(new THREE.Mesh(
    new THREE.TubeGeometry(coastCurve, 160, 0.035, 6, false),
    new THREE.MeshBasicMaterial({color: noir ? "#e5a76f" : "#d5d7b4", transparent: true, opacity: 0.78}),
  ));

  const route = new THREE.CatmullRomCurve3([
    new THREE.Vector3(-3.2, 0.62, 4.9), new THREE.Vector3(-2.25, 1.25, 2.7),
    new THREE.Vector3(-0.8, 1.5, 0.7), new THREE.Vector3(1.1, 1.0, -1.2),
    new THREE.Vector3(2.7, 0.56, -4.5),
  ]);
  scene.add(new THREE.Mesh(
    new THREE.TubeGeometry(route, 120, 0.045, 8, false),
    new THREE.MeshStandardMaterial({
      color: noir ? "#ff684f" : "#ffe47c",
      emissive: noir ? "#e33323" : "#ad7c21", emissiveIntensity: 0.8, roughness: 0.4,
    }),
  ));
  const rings: any[] = [];
  [route.getPointAt(0.03), route.getPointAt(0.98)].forEach((point, i) => {
    const pin = new THREE.Mesh(
      new THREE.SphereGeometry(i === 0 ? 0.19 : 0.23, 18, 14),
      new THREE.MeshStandardMaterial({
        color: i === 0 ? "#fff1cf" : noir ? "#ff4e38" : "#fff07e",
        emissive: i === 0 ? "#b4d5cf" : noir ? "#ef2f20" : "#d28a22", emissiveIntensity: 1.1,
      }),
    );
    pin.position.copy(point); scene.add(pin);
    const ring = new THREE.Mesh(
      new THREE.TorusGeometry(i === 0 ? 0.33 : 0.42, 0.025, 8, 48),
      new THREE.MeshBasicMaterial({color: i === 0 ? "#d8f0df" : noir ? "#ff6249" : "#ffe47c", transparent: true, opacity: 0.8}),
    );
    ring.rotation.x = Math.PI / 2; ring.position.copy(point); ring.position.y += 0.08;
    scene.add(ring); rings.push(ring);
  });

  const aircraft = new THREE.Group();
  const fuselage = new THREE.Mesh(
    new THREE.CylinderGeometry(0.09, 0.12, 1.15, 12),
    new THREE.MeshStandardMaterial({color: "#e8ece8", metalness: 0.32, roughness: 0.38}),
  );
  fuselage.rotation.z = Math.PI / 2; aircraft.add(fuselage);
  const wing = new THREE.Mesh(new THREE.BoxGeometry(0.16, 0.82, 0.14), new THREE.MeshStandardMaterial({color: "#cfd9d7"}));
  wing.position.x = -0.05; aircraft.add(wing);
  const tail = new THREE.Mesh(new THREE.BoxGeometry(0.11, 0.31, 0.09), new THREE.MeshStandardMaterial({color: "#cfd9d7"}));
  tail.position.x = -0.48; aircraft.add(tail);
  aircraft.scale.setScalar(0.72); scene.add(aircraft);

  const cloudMaterial = new THREE.MeshBasicMaterial({
    color: noir ? "#8a9aa7" : "#d2e7e4", transparent: true, opacity: noir ? 0.10 : 0.12, depthWrite: false,
  });
  const clouds: any[] = [];
  for (let i = 0; i < 7; i += 1) {
    const cloud = new THREE.Mesh(new THREE.SphereGeometry(1, 12, 8), cloudMaterial);
    cloud.scale.set(1.25 + (i % 3) * 0.45, 0.12, 0.65 + (i % 2) * 0.25);
    cloud.position.set(Math.sin(i * 7.13) * 5.2, 2.1 + (i % 3) * 0.25, Math.cos(i * 4.37) * 7.4);
    scene.add(cloud); clouds.push(cloud);
  }

  return {
    scene, camera,
    update: (time: number, progress = 0.5) => {
      const travel = 0.04 + clamp01(progress) * 0.92;
      const point = route.getPointAt(travel);
      aircraft.position.copy(point);
      aircraft.position.y += 0.25 + Math.sin(time * 1.3) * 0.045;
      aircraft.lookAt(route.getPointAt(Math.min(0.999, travel + 0.006)));
      aircraft.rotateY(Math.PI / 2);
      rings.forEach((ring, i) => ring.scale.setScalar(1 + 0.12 * Math.sin(time * 2.3 + i * 1.4)));
      clouds.forEach((cloud, i) => {
        cloud.position.x = Math.sin(i * 7.13 + time * 0.035) * 5.2;
        cloud.position.z = Math.cos(i * 4.37 + time * 0.03) * 7.4;
      });
      camera.position.x = Math.sin(time * 0.09) * 0.52;
      camera.position.z = 21 + Math.sin(time * 0.07) * 0.45;
      camera.lookAt(0, 0.05, 0);
    },
  };
}

function makePerson(scene: any, x: number, z: number, color: string, lean: number) {
  const group = new THREE.Group();
  const body = new THREE.Mesh(
    new THREE.CapsuleGeometry(0.31, 0.85, 4, 8),
    new THREE.MeshStandardMaterial({color, roughness: 0.92}),
  );
  body.position.y = 0.78; body.rotation.z = lean; group.add(body);
  const head = new THREE.Mesh(
    new THREE.SphereGeometry(0.28, 18, 14),
    new THREE.MeshStandardMaterial({color: "#111722", roughness: 0.98}),
  );
  head.position.y = 1.52; group.add(head);
  for (const side of [-1, 1]) {
    const arm = new THREE.Mesh(
      new THREE.CylinderGeometry(0.075, 0.11, 0.78, 8),
      new THREE.MeshStandardMaterial({color, roughness: 0.9}),
    );
    arm.position.set(side * 0.39, 0.88, -0.02); arm.rotation.z = side * -0.34; group.add(arm);
  }
  group.position.set(x, 0.12, z); scene.add(group);
  return group;
}

function makeNoirScene(width: number, height: number): SceneBundle {
  const scene = new THREE.Scene();
  scene.background = new THREE.Color("#080f1d");
  scene.fog = new THREE.FogExp2("#080f1d", 0.032);
  const camera = new THREE.PerspectiveCamera(34, width / height, 0.1, 100);
  camera.position.set(10.8, 12.2, 15.5); camera.lookAt(0, 0.7, 0);
  scene.add(new THREE.HemisphereLight("#8aa1be", "#090d15", 0.78));
  const key = new THREE.SpotLight("#ffc17b", 180, 38, Math.PI / 5, 0.72, 1.6);
  key.position.set(-5, 12, 7); key.target.position.set(0, 0, 0); scene.add(key, key.target);
  const red = new THREE.PointLight("#f34235", 42, 18); red.position.set(5, 4, -4); scene.add(red);
  const blue = new THREE.PointLight("#2a8fb7", 28, 20); blue.position.set(-5, 4, -2); scene.add(blue);

  const floor = new THREE.Mesh(new THREE.PlaneGeometry(28, 28), new THREE.MeshStandardMaterial({color: "#101c2b", roughness: 0.95, metalness: 0.05}));
  floor.rotation.x = -Math.PI / 2; floor.position.y = -0.22; scene.add(floor);
  const grid = new THREE.GridHelper(26, 32, "#4b2932", "#1a2a3a");
  grid.position.y = -0.18;
  (Array.isArray(grid.material) ? grid.material : [grid.material]).forEach((m: any) => {m.transparent = true; m.opacity = 0.22;});
  scene.add(grid);

  const plinth = new THREE.Mesh(new THREE.BoxGeometry(9.4, 0.42, 10.6), new THREE.MeshStandardMaterial({color: "#1a2735", roughness: 0.8, metalness: 0.18}));
  plinth.position.y = 0.03; scene.add(plinth);
  const backWall = new THREE.Mesh(new THREE.BoxGeometry(9.4, 5.4, 0.25), new THREE.MeshStandardMaterial({color: "#111b2a", roughness: 0.98}));
  backWall.position.set(0, 2.82, -5.18); scene.add(backWall);
  const sideWall = new THREE.Mesh(new THREE.BoxGeometry(0.25, 5.4, 10.4), new THREE.MeshStandardMaterial({color: "#172232", roughness: 0.98}));
  sideWall.position.set(-4.58, 2.82, 0); scene.add(sideWall);

  for (let i = 0; i < 3; i += 1) {
    const rack = new THREE.Mesh(new THREE.BoxGeometry(1.02, 3.25, 0.72), new THREE.MeshStandardMaterial({color: "#0b111b", metalness: 0.45, roughness: 0.52}));
    rack.position.set(-3.05 + i * 1.3, 1.9, -4.7); scene.add(rack);
    for (let row = 0; row < 6; row += 1) {
      const panel = new THREE.Mesh(new THREE.BoxGeometry(0.78, 0.34, 0.035), new THREE.MeshStandardMaterial({color: "#14283b", emissive: "#0b5577", emissiveIntensity: 0.72}));
      panel.position.set(rack.position.x, 0.66 + row * 0.48, -4.32); scene.add(panel);
      for (let dot = 0; dot < 2; dot += 1) {
        const led = new THREE.Mesh(new THREE.SphereGeometry(0.035, 8, 6), new THREE.MeshBasicMaterial({color: (row + dot + i) % 4 === 0 ? "#ff5c43" : "#69d6d2"}));
        led.position.set(rack.position.x - 0.26 + dot * 0.5, panel.position.y, -4.26); scene.add(led);
      }
    }
  }

  const desk = new THREE.Mesh(new THREE.BoxGeometry(5.9, 0.28, 3.15), new THREE.MeshStandardMaterial({color: "#543d32", roughness: 0.76, metalness: 0.05}));
  desk.position.set(0.55, 1.15, 0.5); scene.add(desk);
  for (const x of [-1.8, 2.8]) {
    const leg = new THREE.Mesh(new THREE.BoxGeometry(0.22, 1.08, 0.22), new THREE.MeshStandardMaterial({color: "#252d35", metalness: 0.3}));
    leg.position.set(x, 0.54, 0.5); scene.add(leg);
  }
  const paperColors = ["#d7c9a8", "#c5c0ad", "#aa9c82"];
  for (let i = 0; i < 4; i += 1) {
    const paper = new THREE.Mesh(new THREE.BoxGeometry(1.25, 0.025, 1.55), new THREE.MeshStandardMaterial({color: paperColors[i % paperColors.length], roughness: 1}));
    paper.position.set(-1.28 + (i % 2) * 1.55, 1.33 + i * 0.012, 0.1 + Math.floor(i / 2) * 0.94);
    paper.rotation.y = (i % 2 ? -1 : 1) * 0.12; scene.add(paper);
    const mark = new THREE.Mesh(new THREE.BoxGeometry(0.76, 0.012, 0.045), new THREE.MeshBasicMaterial({color: i === 1 ? "#b6372e" : "#56606a"}));
    mark.position.set(paper.position.x, paper.position.y + 0.025, paper.position.z - 0.28); scene.add(mark);
  }
  const monitor = new THREE.Mesh(new THREE.BoxGeometry(1.95, 1.25, 0.14), new THREE.MeshStandardMaterial({color: "#080d15", metalness: 0.48, roughness: 0.28}));
  monitor.position.set(1.75, 2.08, -0.55); scene.add(monitor);
  const screen = new THREE.Mesh(new THREE.PlaneGeometry(1.72, 1.02), new THREE.MeshBasicMaterial({color: "#16364b"}));
  screen.position.set(1.75, 2.08, -0.46); scene.add(screen);
  for (let i = 0; i < 4; i += 1) {
    const line = new THREE.Mesh(new THREE.BoxGeometry(1.25 - i * 0.12, 0.045, 0.012), new THREE.MeshBasicMaterial({color: i === 1 ? "#e15a49" : "#4a9db0"}));
    line.position.set(1.63, 2.34 - i * 0.19, -0.445); scene.add(line);
  }

  const people = [makePerson(scene, -2.0, 2.4, "#273947", -0.18), makePerson(scene, 3.25, -0.5, "#3b3437", 0.15)];
  const path = new THREE.CatmullRomCurve3([
    new THREE.Vector3(-3.7, 0.29, 3.7), new THREE.Vector3(-2.5, 0.32, 2.0),
    new THREE.Vector3(-0.8, 0.34, 2.25), new THREE.Vector3(0.8, 0.32, 0.5),
    new THREE.Vector3(3.1, 0.32, -2.6),
  ]);
  scene.add(new THREE.Mesh(new THREE.TubeGeometry(path, 80, 0.025, 6, false), new THREE.MeshBasicMaterial({color: "#df4a3c", transparent: true, opacity: 0.82})));
  const target = new THREE.Mesh(new THREE.TorusGeometry(0.55, 0.028, 8, 56), new THREE.MeshBasicMaterial({color: "#ff5a46", transparent: true, opacity: 0.9}));
  target.rotation.x = Math.PI / 2; target.position.set(3.1, 0.34, -2.6); scene.add(target);

  const particlePositions: number[] = [];
  for (let i = 0; i < 220; i += 1) {
    particlePositions.push(Math.sin(i * 127.1) * 7.4, 0.5 + ((i * 37) % 100) / 100 * 6.8, Math.cos(i * 71.7) * 7.4);
  }
  const dustGeometry = new THREE.BufferGeometry();
  dustGeometry.setAttribute("position", new THREE.Float32BufferAttribute(particlePositions, 3));
  const dust = new THREE.Points(dustGeometry, new THREE.PointsMaterial({color: "#9ab4c1", size: 0.035, transparent: true, opacity: 0.42}));
  scene.add(dust);

  return {
    scene, camera,
    update: (time: number) => {
      camera.position.x = 10.8 + Math.sin(time * 0.07) * 0.34;
      camera.position.z = 15.5 + Math.sin(time * 0.05) * 0.35;
      camera.lookAt(0, 0.75, 0);
      target.scale.setScalar(1 + 0.08 * Math.sin(time * 2.1));
      people[0].rotation.y = Math.sin(time * 0.4) * 0.05;
      people[1].rotation.y = Math.cos(time * 0.35) * 0.05;
      dust.rotation.y = time * 0.012;
    },
  };
}

export const ThreeExplainer: React.FC<SceneProps> = ({mode, scene, treatment = "cinematic", spanStart = 0}) => {
  const canvasRef = useRef<HTMLCanvasElement>(null);
  const rendererRef = useRef<any>(null);
  const bundleRef = useRef<SceneBundle | null>(null);
  const handleRef = useRef<number | null>(null);
  const frame = useCurrentFrame();
  const {fps, width: canvasWidth, height: canvasHeight} = useVideoConfig();
  if (handleRef.current === null) handleRef.current = delayRender("Initializing " + mode + " Three.js scene");

  useLayoutEffect(() => {
    let renderer: any;
    try {
      const canvas = canvasRef.current;
      if (!canvas) throw new Error("Three.js explainer canvas was not mounted");
      const scale = Math.min(1, 720 / canvasWidth, 1280 / canvasHeight);
      const width = Math.max(1, Math.round(canvasWidth * scale));
      const height = Math.max(1, Math.round(canvasHeight * scale));
      renderer = new THREE.WebGLRenderer({canvas, antialias: true, alpha: false, powerPreference: "low-power"});
      renderer.setPixelRatio(1);
      renderer.setSize(width, height, false);
      renderer.outputColorSpace = THREE.SRGBColorSpace;
      renderer.toneMapping = THREE.ACESFilmicToneMapping;
      renderer.toneMappingExposure = 1.05;
      renderer.setClearColor(mode === "map3d" ? "#073442" : "#080f1d", 1);
      const conceptBundle = (mode === "map3d" || scene.visual_scene)
        ? makeConceptScene(width, height, scene, treatment)
        : null;
      bundleRef.current = mode === "map3d"
        ? conceptBundle || makeMapScene(width, height, treatment)
        : conceptBundle || makeNoirScene(width, height);
      rendererRef.current = renderer;
      bundleRef.current.update(0);
      renderer.render(bundleRef.current.scene, bundleRef.current.camera);
      continueRender(handleRef.current as number);
    } catch (error) {
      cancelRender(error instanceof Error ? error : new Error(String(error)));
    }
    return () => {
      if (bundleRef.current) {
        bundleRef.current.scene.traverse((object: any) => {
          object.geometry?.dispose?.();
          if (object.material) {
            const mats = Array.isArray(object.material) ? object.material : [object.material];
            mats.forEach((material: any) => material.dispose?.());
          }
        });
      }
      renderer?.dispose?.();
      rendererRef.current = null;
      bundleRef.current = null;
    };
  }, [canvasWidth, canvasHeight, mode, treatment]);

  useLayoutEffect(() => {
    const renderer = rendererRef.current, bundle = bundleRef.current;
    if (!renderer || !bundle) return;
    const localTime = spanStart + frame / fps;
    const beats = Array.isArray(scene.steps) ? scene.steps : Array.isArray(scene.nodes) ? scene.nodes : [];
    const visible = beats.filter((beat: any, index: number) => {
      const at = Number(beat.at);
      return Number.isFinite(at) && at > 0 ? localTime >= at : frame / fps >= (index + 1) * 0.8;
    }).length;
    const progress = beats.length ? Math.max(0.08, visible / beats.length) : clamp01(frame / fps / 6);
    bundle.update(frame / fps, progress, localTime);
    renderer.render(bundle.scene, bundle.camera);
  }, [frame, fps, spanStart, scene]);

  const localTime = spanStart + frame / fps;
  const kicker = String(scene.kicker || (mode === "map3d" ? "FIELD MAP" : "CASE FILE")).toUpperCase();
  const title = String(scene.title || (mode === "map3d" ? "A changing landscape" : "The evidence trail"));
  const titleLines = Array.isArray(scene.title_lines) ? scene.title_lines : [title];
  const conceptText = [title, kicker, ...(Array.isArray(scene.steps) ? scene.steps.map((item: any) => item.text || "") : [])].join(" ").toLowerCase();
  const isConceptScene = Boolean(scene.visual_scene) || /inaction|incompetence|guitar|ukulele|banjo|fretboard|complex|attainable|task|potential/.test(conceptText);
  const footer = scene.visual_scene
    ? "SUBJECT // RELATIONSHIP // STATE CHANGE"
    : /inaction|incompetence/.test(conceptText)
    ? "POTENTIAL // INACTION // INCOMPETENCE"
    : /guitar|ukulele|banjo|fretboard/.test(conceptText)
      ? "STRINGS // PRACTICE // 20-HOUR TARGET"
      : /complex|attainable|task|potential/.test(conceptText)
        ? "COMPLEXITY // COMPONENTS // PROGRESSION"
        : mode === "map3d" ? "3D JOURNEY // MILESTONES // OUTCOME" : "DOSSIER // EVIDENCE // TIMELINE";
  const beats = Array.isArray(scene.steps) ? scene.steps : Array.isArray(scene.nodes) ? scene.nodes : [];
  const visibleBeats = beats.filter((beat: any, index: number) => {
    const at = Number(beat.at);
    return Number.isFinite(at) && at > 0 ? localTime >= at : frame / fps >= (index + 1) * 0.8;
  });
  const labels = visibleBeats.map((beat: any) => String(beat.text || "")).filter(Boolean).slice(-3);
  const connectionEvidence = new Set(
    (scene.visual_scene?.connections || [])
      .map((link: any) => String(link.evidence || link.relation || "").trim().toLowerCase())
      .filter(Boolean),
  );
  // The relationship line already presents its evidence. Do not repeat the
  // same transcript phrase as a second action chip; the 3D action still runs.
  const visibleActions = (scene.visual_scene?.actions || []).filter((action: any) => {
    const evidence = String(action.evidence || action.action || "").trim().toLowerCase();
    return evidence && !connectionEvidence.has(evidence);
  });
  const progress = beats.length ? Math.max(0.08, visibleBeats.length / beats.length) : clamp01(frame / fps / Math.max(1, (scene.duration || 6)));

  return (
    <div style={{position: "absolute", inset: 0, overflow: "hidden", background: mode === "map3d" ? "#073442" : "#080f1d"}}>
      <canvas ref={canvasRef} style={{position: "absolute", inset: 0, width: "100%", height: "100%"}} />
      <div style={{position: "absolute", left: 72, right: 72, top: 154, fontFamily: "Inter", fontWeight: 700, color: "#fff", textShadow: "0 3px 18px rgba(0,0,0,.72)"}}>
        <div style={{fontSize: 27, letterSpacing: 5, color: mode === "map3d" ? "#f1d786" : "#f07960", marginBottom: 17}}>{kicker}</div>
        {titleLines.map((line: string, i: number) => <div key={i} style={{fontSize: 67, lineHeight: 1.06, maxWidth: 780}}>{line}</div>)}
      </div>
      {labels.length > 0 && !(mode === "map3d" && isConceptScene) ? (
        <div style={{position: "absolute", left: 72, right: 72, top: 1250, display: "flex", flexDirection: "column", gap: 13}}>
          {labels.map((label: string, i: number) => (
            <div key={i} style={{
              alignSelf: "flex-start", maxWidth: 710, padding: "12px 20px",
              background: mode === "map3d" ? "rgba(5,35,47,.78)" : "rgba(12,18,29,.84)",
              border: "1px solid " + (mode === "map3d" ? "rgba(240,220,160,.48)" : "rgba(227,90,74,.55)"),
              borderRadius: 7, color: "#f4f0e5", fontFamily: "Inter",
              fontWeight: 700, fontSize: 28, letterSpacing: 0.5,
            }}>{label.toUpperCase()}</div>
          ))}
        </div>
      ) : null}
      {Array.isArray(scene.visual_scene?.objects) && scene.visual_scene.objects.length > 0 ? (
        <div style={{position: "absolute", left: 72, right: 72, bottom: 365, display: "flex", justifyContent: "center", flexWrap: "wrap", gap: 12}}>
          {scene.visual_scene.objects.map((object: any) => (
            <div key={object.id} style={{
              padding: "8px 14px", borderRadius: 5,
              border: "1px solid rgba(225,198,139,.42)",
              background: "rgba(7,18,28,.72)", color: "#f4e8cb",
              fontFamily: "Inter", fontSize: 20, fontWeight: 700,
              letterSpacing: 1.2, textTransform: "uppercase",
            }}>{String(object.label || "").slice(0, 26)}</div>
          ))}
        </div>
      ) : null}
      {Array.isArray(scene.visual_scene?.connections) && scene.visual_scene.connections.length > 0 ? (
        <div style={{position: "absolute", left: 72, right: 72, bottom: 285, display: "flex", justifyContent: "center", flexWrap: "wrap", gap: 10}}>
          {scene.visual_scene.connections.map((link: any, index: number) => (
            <div key={"link-" + index} style={{
              padding: "7px 12px", borderRadius: 4,
              border: "1px solid rgba(105,198,191,.45)",
              background: "rgba(5,26,34,.78)", color: "#d5f0e9",
              fontFamily: "Inter", fontSize: 19, fontWeight: 650,
              letterSpacing: 0.4,
            }}>{String(link.evidence || link.relation || "").slice(0, 52).toUpperCase()}</div>
          ))}
        </div>
      ) : null}
      {visibleActions.length > 0 ? (
        <div style={{position: "absolute", left: 72, right: 72, bottom: 220, display: "flex", justifyContent: "center", flexWrap: "wrap", gap: 10}}>
          {visibleActions.map((action: any, index: number) => (
            <div key={"action-" + index} style={{
              padding: "6px 11px", borderRadius: 4,
              border: "1px solid rgba(224,148,111,.45)",
              background: "rgba(38,18,17,.74)", color: "#f2d1b3",
              fontFamily: "Inter", fontSize: 17, fontWeight: 650,
              letterSpacing: 0.35,
            }}>{String(action.evidence || action.action || "").slice(0, 52).toUpperCase()}</div>
          ))}
        </div>
      ) : null}
      <div style={{position: "absolute", left: 72, bottom: 155, color: "rgba(235,241,241,.74)", fontFamily: "monospace", fontSize: 17, letterSpacing: 2.5}}>
        {footer}
      </div>
    </div>
  );
};
