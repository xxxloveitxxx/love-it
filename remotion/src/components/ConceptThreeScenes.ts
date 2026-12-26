import * as THREE from "three";

export type ConceptSceneBundle = {
  scene: any;
  camera: any;
  update: (time: number, progress?: number, clipTime?: number) => void;
};

const clamp01 = (value: number) => Math.max(0, Math.min(1, value));
const smooth = (value: number) => {
  const t = clamp01(value);
  return t * t * (3 - 2 * t);
};

function addLighting(scene: any, warm = false) {
  scene.add(new THREE.HemisphereLight(warm ? "#d8e5f1" : "#b7c9df", "#141c2c", 1.5));
  const key = new THREE.DirectionalLight(warm ? "#ffd09a" : "#f2f6ff", 2.7);
  key.position.set(-6, 10, 9);
  scene.add(key);
  const rim = new THREE.PointLight(warm ? "#ff9c58" : "#42d7d0", 38, 24);
  rim.position.set(5, 4, -4);
  scene.add(rim);
}

function makeGuitarPractice(width: number, height: number, duration = 4.5): ConceptSceneBundle {
  const scene = new THREE.Scene();
  scene.background = new THREE.Color("#101c29");
  scene.fog = new THREE.Fog("#101c29", 18, 42);
  const camera = new THREE.PerspectiveCamera(36, width / height, 0.1, 100);
  // Tight instrument close-up: the strings, fretting hand and strumming motion
  // must be large enough to read in a 9:16 short.
  camera.position.set(0.55, 1.2, 12.2);
  camera.lookAt(0, 0.35, 0);
  addLighting(scene, true);

  const floor = new THREE.Mesh(
    new THREE.PlaneGeometry(36, 36),
    new THREE.MeshStandardMaterial({color: "#172635", roughness: 0.9}),
  );
  floor.rotation.x = -Math.PI / 2;
  floor.position.set(0, -4.0, -1.0);
  scene.add(floor);

  // A restrained 20-marker practice ring gives the spoken 20-hour claim a visible scale.
  const ring = new THREE.Mesh(
    new THREE.TorusGeometry(3.65, 0.025, 8, 120),
    new THREE.MeshBasicMaterial({color: "#e0b878", transparent: true, opacity: 0.28}),
  );
  ring.position.set(0, -0.55, -1.35);
  scene.add(ring);
  const hourMarkers: any[] = [];
  for (let i = 0; i < 20; i += 1) {
    const angle = -Math.PI * 0.85 + (i / 19) * Math.PI * 1.7;
    const marker = new THREE.Mesh(
      new THREE.SphereGeometry(i % 5 === 0 ? 0.095 : 0.062, 12, 10),
      new THREE.MeshStandardMaterial({
        color: "#6d7886",
        emissive: "#000000",
        roughness: 0.35,
        metalness: 0.25,
      }),
    );
    marker.position.set(Math.cos(angle) * 3.65, -0.55 + Math.sin(angle) * 3.65, -1.25);
    scene.add(marker);
    hourMarkers.push(marker);
  }

  const guitar = new THREE.Group();
  guitar.scale.setScalar(0.92);
  guitar.position.set(-0.08, -0.62, 0);
  guitar.rotation.z = -0.10;
  scene.add(guitar);

  const bodyShape = new THREE.Shape();
  bodyShape.moveTo(0, -3.15);
  bodyShape.bezierCurveTo(-1.2, -3.08, -1.55, -2.3, -1.08, -1.55);
  bodyShape.bezierCurveTo(-1.82, -0.72, -1.42, 0.1, -0.62, 0.24);
  bodyShape.bezierCurveTo(-0.28, 0.32, -0.18, 0.1, 0, 0.02);
  bodyShape.bezierCurveTo(0.18, 0.1, 0.28, 0.32, 0.62, 0.24);
  bodyShape.bezierCurveTo(1.42, 0.1, 1.82, -0.72, 1.08, -1.55);
  bodyShape.bezierCurveTo(1.55, -2.3, 1.2, -3.08, 0, -3.15);
  bodyShape.closePath();
  const body = new THREE.Mesh(
    new THREE.ExtrudeGeometry(bodyShape, {
      depth: 0.42, bevelEnabled: true, bevelSegments: 4,
      steps: 1, bevelSize: 0.13, bevelThickness: 0.1,
    }),
    new THREE.MeshPhysicalMaterial({
      color: "#9b542e", roughness: 0.34, metalness: 0.12,
      clearcoat: 0.7, clearcoatRoughness: 0.28,
    }),
  );
  guitar.add(body);

  const soundHole = new THREE.Mesh(
    new THREE.CircleGeometry(0.5, 48),
    new THREE.MeshStandardMaterial({color: "#080d13", roughness: 0.8}),
  );
  soundHole.position.set(0, -1.55, 0.47);
  guitar.add(soundHole);
  const soundRing = new THREE.Mesh(
    new THREE.TorusGeometry(0.54, 0.045, 8, 56),
    new THREE.MeshStandardMaterial({color: "#e0c18e", metalness: 0.38, roughness: 0.32}),
  );
  soundRing.position.set(0, -1.55, 0.49);
  guitar.add(soundRing);

  const neck = new THREE.Mesh(
    new THREE.BoxGeometry(0.54, 4.5, 0.28),
    new THREE.MeshStandardMaterial({color: "#493329", roughness: 0.48, metalness: 0.12}),
  );
  neck.position.set(0, 1.72, 0.26);
  guitar.add(neck);
  const headstock = new THREE.Mesh(
    new THREE.BoxGeometry(0.84, 0.92, 0.27),
    new THREE.MeshStandardMaterial({color: "#613823", roughness: 0.36, metalness: 0.12}),
  );
  headstock.position.set(0, 4.42, 0.26);
  headstock.rotation.z = -0.08;
  guitar.add(headstock);

  const bridge = new THREE.Mesh(
    new THREE.BoxGeometry(0.9, 0.15, 0.15),
    new THREE.MeshStandardMaterial({color: "#e3d6bd", metalness: 0.48, roughness: 0.25}),
  );
  bridge.position.set(0, -2.55, 0.52);
  guitar.add(bridge);

  const frets: any[] = [];
  for (let i = 0; i < 15; i += 1) {
    const fret = new THREE.Mesh(
      new THREE.BoxGeometry(0.56, 0.035, 0.035),
      new THREE.MeshStandardMaterial({
        color: "#bfc6cb", metalness: 0.82, roughness: 0.25,
        emissive: "#000000",
      }),
    );
    fret.position.set(0, -0.25 + i * 0.275, 0.43);
    guitar.add(fret);
    frets.push(fret);
  }

  const strings: any[] = [];
  for (let i = 0; i < 6; i += 1) {
    const string = new THREE.Mesh(
      new THREE.CylinderGeometry(0.012 + i * 0.0014, 0.012 + i * 0.0014, 7.65, 8),
      new THREE.MeshStandardMaterial({
        color: "#d9e0df", metalness: 0.88, roughness: 0.18,
        emissive: "#071018", emissiveIntensity: 0.12,
      }),
    );
    string.position.set(-0.205 + i * 0.082, 0.42, 0.53);
    guitar.add(string);
    strings.push(string);
  }

  for (let i = 0; i < 6; i += 1) {
    const side = i % 2 === 0 ? -1 : 1;
    const peg = new THREE.Mesh(
      new THREE.CylinderGeometry(0.055, 0.055, 0.18, 12),
      new THREE.MeshStandardMaterial({color: "#d2d8dc", metalness: 0.85, roughness: 0.2}),
    );
    peg.rotation.z = Math.PI / 2;
    peg.position.set(side * 0.5, 4.18 - Math.floor(i / 2) * 0.26, 0.22);
    guitar.add(peg);
    const button = new THREE.Mesh(
      new THREE.SphereGeometry(0.075, 12, 10),
      new THREE.MeshStandardMaterial({color: "#e7e0d3", metalness: 0.3, roughness: 0.32}),
    );
    button.position.set(side * 0.63, 4.18 - Math.floor(i / 2) * 0.26, 0.22);
    guitar.add(button);
  }

  // A simple fretting hand travels along the neck as the practice markers illuminate.
  const hand = new THREE.Group();
  const skin = new THREE.MeshStandardMaterial({color: "#c98d6d", roughness: 0.72});
  const palm = new THREE.Mesh(new THREE.SphereGeometry(0.28, 18, 14), skin);
  palm.scale.set(0.92, 1.25, 0.58);
  hand.add(palm);
  // Fingers lie across the fretboard so they visibly press the strings,
  // rather than hanging vertically like a disconnected blob.
  for (let i = 0; i < 4; i += 1) {
    const finger = new THREE.Mesh(new THREE.CapsuleGeometry(0.055, 0.26, 4, 8), skin);
    finger.position.set(0.02, -0.13 + i * 0.105, 0.18);
    finger.rotation.z = Math.PI / 2;
    hand.add(finger);
  }
  const frettingForearm = new THREE.Mesh(
    new THREE.CapsuleGeometry(0.17, 1.02, 5, 10), skin,
  );
  frettingForearm.position.set(-0.62, -0.42, -0.08);
  frettingForearm.rotation.z = -0.42;
  guitar.add(frettingForearm);
  hand.position.set(-0.42, 0.15, 0.72);
  guitar.add(hand);

  // The picking hand crosses the strings above the sound hole on every stroke.
  const strummingArm = new THREE.Group();
  const strummingForearm = new THREE.Mesh(
    new THREE.CapsuleGeometry(0.16, 0.9, 5, 10), skin,
  );
  strummingForearm.position.set(0.98, -0.78, 0.48);
  strummingForearm.rotation.z = -0.5;
  strummingArm.add(strummingForearm);
  const strummingPalm = new THREE.Mesh(new THREE.SphereGeometry(0.22, 18, 14), skin);
  strummingPalm.position.set(0.55, -1.34, 0.76);
  strummingPalm.scale.set(1.05, 0.82, 0.62);
  strummingArm.add(strummingPalm);
  const strummingFingers: any[] = [];
  for (let i = 0; i < 3; i += 1) {
    const finger = new THREE.Mesh(new THREE.CapsuleGeometry(0.045, 0.27, 4, 8), skin);
    finger.position.set(0.42 + i * 0.12, -1.56, 0.79);
    finger.rotation.z = -0.2 + i * 0.08;
    strummingArm.add(finger);
    strummingFingers.push(finger);
  }
  guitar.add(strummingArm);

  const pick = new THREE.Mesh(
    new THREE.ConeGeometry(0.12, 0.3, 3),
    new THREE.MeshStandardMaterial({color: "#f1d28a", metalness: 0.18, roughness: 0.36}),
  );
  pick.position.set(0.72, -2.0, 0.74);
  pick.rotation.z = Math.PI;
  guitar.add(pick);

  return {
    scene,
    camera,
    update: (time: number) => {
      const p = smooth(clamp01(time / Math.max(1, duration)));
      hourMarkers.forEach((marker, index) => {
        const material = marker.material as any;
        const active = index < Math.round(p * hourMarkers.length);
        material.color.set(active ? "#f1cf83" : "#5e7181");
        material.emissive.set(active ? "#e19b3d" : "#000000");
        material.emissiveIntensity = active ? 0.8 + 0.18 * Math.sin(time * 2.4 + index) : 0;
      });
      hand.position.y = -0.25 + p * 1.45;
      hand.rotation.z = Math.sin(time * 1.3) * 0.045;
      // A readable down/up strum cycle. The fingers pass over the sound hole
      // and the strings vibrate in response instead of the whole guitar wobbling.
      const stroke = Math.sin(time * 7.2);
      strummingArm.position.y = stroke * 0.24;
      strummingArm.rotation.z = stroke * 0.10;
      strummingFingers.forEach((finger, index) => {
        finger.rotation.z = -0.2 + index * 0.08 + stroke * 0.08;
      });
      strings.forEach((string, index) => {
        string.rotation.z = Math.sin(time * 14 + index * 0.7) * 0.012;
      });
      frets.forEach((fret, index) => {
        const material = fret.material as any;
        const active = index < Math.round(p * frets.length);
        material.emissive.set(active ? "#b87531" : "#000000");
        material.emissiveIntensity = active ? 0.2 : 0;
      });
      guitar.rotation.y = Math.sin(time * 0.28) * 0.045;
      guitar.rotation.z = -0.10 + Math.sin(time * 0.22) * 0.012;
      camera.position.x = 0.55 + Math.sin(time * 0.12) * 0.18;
      camera.lookAt(0, 0.35, 0);
    },
  };
}


function makeGear(radius: number, color: string) {
  const group = new THREE.Group();
  const metal = new THREE.MeshStandardMaterial({
    color, metalness: 0.72, roughness: 0.3,
    emissive: color, emissiveIntensity: 0.16,
  });
  const ring = new THREE.Mesh(new THREE.TorusGeometry(radius * 0.72, radius * 0.13, 12, 48), metal);
  group.add(ring);
  for (let i = 0; i < 12; i += 1) {
    const angle = (i / 12) * Math.PI * 2;
    const tooth = new THREE.Mesh(
      new THREE.BoxGeometry(radius * 0.31, radius * 0.23, radius * 0.2),
      metal,
    );
    tooth.position.set(Math.cos(angle) * radius * 0.91, Math.sin(angle) * radius * 0.91, 0);
    tooth.rotation.z = angle;
    group.add(tooth);
  }
  const hub = new THREE.Mesh(
    new THREE.CircleGeometry(radius * 0.28, 32),
    new THREE.MeshStandardMaterial({color: "#d5e2e7", metalness: 0.68, roughness: 0.25}),
  );
  hub.position.z = 0.12;
  group.add(hub);
  return group;
}

function makePotentialContrast(width: number, height: number): ConceptSceneBundle {
  const scene = new THREE.Scene();
  scene.background = new THREE.Color("#101a27");
  scene.fog = new THREE.FogExp2("#101a27", 0.026);
  const camera = new THREE.PerspectiveCamera(38, width / height, 0.1, 100);
  camera.position.set(3.4, 6.5, 15.8);
  camera.lookAt(0, 1.2, 0);
  addLighting(scene, true);

  const floor = new THREE.Mesh(
    new THREE.PlaneGeometry(32, 32),
    new THREE.MeshStandardMaterial({color: "#192838", roughness: 0.9}),
  );
  floor.rotation.x = -Math.PI / 2;
  floor.position.y = -0.12;
  scene.add(floor);

  const leftBase = new THREE.Mesh(
    new THREE.BoxGeometry(2.8, 0.36, 2.0),
    new THREE.MeshStandardMaterial({color: "#354354", metalness: 0.24, roughness: 0.62}),
  );
  leftBase.position.set(-1.75, 0.08, 0);
  scene.add(leftBase);
  const rightBase = new THREE.Mesh(
    new THREE.BoxGeometry(2.9, 0.36, 2.0),
    new THREE.MeshStandardMaterial({color: "#294453", metalness: 0.24, roughness: 0.62}),
  );
  rightBase.position.set(1.75, 0.08, 0);
  scene.add(rightBase);

  // The larger golden core is full of visible energy but held behind a stationary cage.
  const coreMaterial = new THREE.MeshStandardMaterial({
    color: "#f4bf69", emissive: "#d98a2e", emissiveIntensity: 1.35,
    metalness: 0.24, roughness: 0.2,
  });
  const core = new THREE.Mesh(new THREE.IcosahedronGeometry(0.86, 2), coreMaterial);
  core.position.set(-1.75, 1.72, 0.12);
  scene.add(core);
  const cageMaterial = new THREE.MeshStandardMaterial({
    color: "#d7a46b", metalness: 0.7, roughness: 0.28,
    emissive: "#633a28", emissiveIntensity: 0.25,
  });
  const cage = new THREE.Group();
  for (const x of [-2.82, -0.68]) {
    const post = new THREE.Mesh(new THREE.BoxGeometry(0.1, 2.35, 0.12), cageMaterial);
    post.position.set(x, 1.72, 0.98);
    cage.add(post);
  }
  const crossbar = new THREE.Mesh(new THREE.BoxGeometry(2.25, 0.11, 0.12), cageMaterial);
  crossbar.position.set(-1.75, 2.86, 0.98);
  cage.add(crossbar);
  scene.add(cage);
  const coreHalo = new THREE.Mesh(
    new THREE.TorusGeometry(1.17, 0.04, 8, 64),
    new THREE.MeshBasicMaterial({color: "#f2bf71", transparent: true, opacity: 0.78}),
  );
  coreHalo.position.set(-1.75, 1.72, 0.45);
  scene.add(coreHalo);

  // The smaller mechanism is imperfect-looking but in motion: gears engage and turn.
  const gearA = makeGear(0.82, "#5ca6ad");
  gearA.position.set(1.18, 1.62, 0.45);
  scene.add(gearA);
  const gearB = makeGear(0.52, "#d6a46b");
  gearB.position.set(2.25, 1.78, 0.6);
  scene.add(gearB);
  const gearC = makeGear(0.38, "#83b5ad");
  gearC.position.set(1.68, 2.58, 0.38);
  scene.add(gearC);

  const statusLight = new THREE.Mesh(
    new THREE.SphereGeometry(0.13, 16, 12),
    new THREE.MeshStandardMaterial({color: "#6df0c2", emissive: "#1bcb98", emissiveIntensity: 1.4}),
  );
  statusLight.position.set(2.68, 0.48, 0.82);
  scene.add(statusLight);
  const divider = new THREE.Mesh(
    new THREE.BoxGeometry(0.035, 3.3, 0.04),
    new THREE.MeshBasicMaterial({color: "#8194a8", transparent: true, opacity: 0.28}),
  );
  divider.position.set(0, 1.6, 0);
  scene.add(divider);

  return {
    scene,
    camera,
    update: (time: number, progress = 0.2) => {
      const reveal = smooth(progress);
      // The unused core remains trapped and bright; the comparison mechanism gains motion
      // as the narration reaches the contrast with incompetence.
      core.rotation.y = Math.sin(time * 0.22) * 0.05;
      core.scale.setScalar(1 + 0.035 * Math.sin(time * 1.8));
      coreMaterial.emissiveIntensity = 1.15 + 0.25 * Math.sin(time * 1.8);
      coreHalo.scale.setScalar(1 + 0.035 * Math.sin(time * 1.2));
      gearA.rotation.z = time * (0.26 + reveal * 0.38);
      gearB.rotation.z = -time * (0.42 + reveal * 0.55);
      gearC.rotation.z = time * (0.52 + reveal * 0.62);
      statusLight.material.emissiveIntensity = 0.6 + reveal * 1.2;
      camera.position.x = 3.4 + Math.sin(time * 0.08) * 0.22;
      camera.lookAt(0, 1.2, 0);
    },
  };
}

function makeTaskBreakdown(width: number, height: number): ConceptSceneBundle {
  const scene = new THREE.Scene();
  scene.background = new THREE.Color("#101724");
  scene.fog = new THREE.FogExp2("#101724", 0.025);
  const camera = new THREE.PerspectiveCamera(38, width / height, 0.1, 100);
  camera.position.set(5.5, 7.5, 15.5);
  camera.lookAt(0, 1.2, 0);
  addLighting(scene, false);

  const floor = new THREE.Mesh(
    new THREE.PlaneGeometry(32, 32),
    new THREE.MeshStandardMaterial({color: "#192737", roughness: 0.88, metalness: 0.05}),
  );
  floor.rotation.x = -Math.PI / 2;
  floor.position.y = -0.12;
  scene.add(floor);
  const grid = new THREE.GridHelper(22, 22, "#40546b", "#25384a");
  grid.position.y = -0.09;
  (Array.isArray(grid.material) ? grid.material : [grid.material]).forEach((material: any) => {
    material.transparent = true;
    (material as any).opacity = 0.2;
  });
  scene.add(grid);

  const startPositions = [
    [-0.78, 0.72, 0.28], [0.2, 0.78, 0.42], [-0.35, 1.72, -0.34],
    [0.62, 1.68, -0.25], [-0.84, 2.68, 0.0], [0.22, 2.56, 0.38],
    [0.95, 1.02, -0.48], [-0.05, 3.48, -0.24],
  ];
  const endPositions = [
    [-2.0, 0.48, 1.15], [-1.34, 0.96, 0.62], [-0.68, 1.44, 0.08],
    [0.0, 1.92, -0.48], [0.7, 2.4, -1.02], [1.4, 2.88, -1.56],
    [2.05, 3.36, -2.08], [2.7, 3.84, -2.6],
  ];
  const palette = ["#4c6379", "#58738a", "#63859b", "#6e93a4", "#849c9b", "#c39a62", "#dcad68", "#f0c77c"];
  const blocks: Array<{mesh: any; initial: any; final: any; initialRotation: any; material: any}> = [];

  startPositions.forEach((position, index) => {
    const size = 0.78 + (index % 3) * 0.08;
    const material = new THREE.MeshStandardMaterial({
      color: "#384a5c",
      roughness: 0.46,
      metalness: 0.24,
      emissive: "#142333",
      emissiveIntensity: 0.26,
    });
    const mesh = new THREE.Mesh(new THREE.BoxGeometry(size, size, size), material);
    const initial = new THREE.Vector3(position[0], position[1], position[2]);
    const end = endPositions[index];
    const final = new THREE.Vector3(end[0], end[1], end[2]);
    const initialRotation = new THREE.Euler(0.22 * (index % 2), 0.32 * (index % 3), 0.18 * (index % 2));
    mesh.position.copy(initial);
    mesh.rotation.copy(initialRotation);
    scene.add(mesh);

    const edges = new THREE.LineSegments(
      new THREE.EdgesGeometry(mesh.geometry),
      new THREE.LineBasicMaterial({color: "#9cb2c4", transparent: true, opacity: 0.48}),
    );
    mesh.add(edges);
    blocks.push({mesh, initial, final, initialRotation, material});
  });

  const wires: any[] = [];
  for (let index = 0; index < startPositions.length - 1; index += 1) {
    const aPosition = startPositions[index];
    const bPosition = startPositions[index + 1];
    const a = new THREE.Vector3(aPosition[0], aPosition[1], aPosition[2]);
    const b = new THREE.Vector3(bPosition[0], bPosition[1], bPosition[2]);
    const curve = new THREE.CatmullRomCurve3([
      a, a.clone().lerp(b, 0.35).add(new THREE.Vector3(0.5 * (index % 2 ? -1 : 1), 0.45, 0.2)),
      b,
    ]);
    const wire = new THREE.Mesh(
      new THREE.TubeGeometry(curve, 24, 0.025, 6, false),
      new THREE.MeshBasicMaterial({color: "#e16a5c", transparent: true, opacity: 0.78}),
    );
    scene.add(wire);
    wires.push(wire);
  }

  const steps = endPositions.map((position, index) => {
    const platform = new THREE.Mesh(
      new THREE.BoxGeometry(0.88, 0.13, 0.9),
      new THREE.MeshStandardMaterial({color: palette[index], roughness: 0.62, metalness: 0.1}),
    );
    platform.position.set(position[0], position[1] - 0.455, position[2]);
    platform.scale.setScalar(0.01);
    scene.add(platform);
    return platform;
  });

  const goal = new THREE.Group();
  const portal = new THREE.Mesh(
    new THREE.TorusGeometry(0.58, 0.07, 12, 64),
    new THREE.MeshStandardMaterial({
      color: "#f3d18a", emissive: "#d58d36", emissiveIntensity: 1.25,
      metalness: 0.35, roughness: 0.22,
    }),
  );
  goal.add(portal);
  const core = new THREE.Mesh(
    new THREE.IcosahedronGeometry(0.32, 1),
    new THREE.MeshStandardMaterial({color: "#fff0bc", emissive: "#e7a94d", emissiveIntensity: 1.4}),
  );
  goal.add(core);
  goal.position.set(3.25, 4.55, -3.05);
  goal.scale.setScalar(0.01);
  scene.add(goal);

  return {
    scene,
    camera,
    update: (time: number, progress = 0.1) => {
      // The first spoken beat shows the intimidating cluster. The next beat
      // progressively separates it into a climbable sequence of smaller steps.
      const unfold = smooth((clamp01(progress) - 0.48) / 0.52);
      blocks.forEach((block, index) => {
        block.mesh.position.lerpVectors(block.initial, block.final, unfold);
        block.mesh.rotation.set(
          THREE.MathUtils.lerp(block.initialRotation.x, 0, unfold),
          THREE.MathUtils.lerp(block.initialRotation.y, 0, unfold) + Math.sin(time * 0.5 + index) * 0.012,
          THREE.MathUtils.lerp(block.initialRotation.z, 0, unfold),
        );
        block.material.color.set("#384a5c").lerp(new THREE.Color(palette[index]), unfold);
        block.material.emissive.set("#142333").lerp(new THREE.Color("#6d4d29"), unfold);
        block.material.emissiveIntensity = 0.26 + unfold * 0.36;
      });
      wires.forEach((wire, index) => {
        const material = wire.material as any;
        material.opacity = 0.78 * (1 - unfold);
        wire.visible = material.opacity > 0.025;
      });
      steps.forEach((step, index) => {
        const local = smooth((unfold - index * 0.055) / 0.42);
        step.scale.setScalar(Math.max(0.01, local));
      });
      goal.scale.setScalar(Math.max(0.01, unfold));
      goal.rotation.z = Math.sin(time * 1.2) * 0.08;
      core.rotation.y = time * 0.8;
      camera.position.set(5.5 - unfold * 1.1, 7.5 - unfold * 0.5, 15.5 - unfold * 1.2);
      camera.lookAt(0, 1.2, 0);
    },
  };
}

function makeStepJourney(width: number, height: number): ConceptSceneBundle {
  const scene = new THREE.Scene();
  scene.background = new THREE.Color("#101c29");
  scene.fog = new THREE.FogExp2("#101c29", 0.025);
  const camera = new THREE.PerspectiveCamera(38, width / height, 0.1, 100);
  camera.position.set(5.4, 6.8, 15.8);
  camera.lookAt(0, 1.0, 0);
  addLighting(scene, false);

  const floor = new THREE.Mesh(
    new THREE.PlaneGeometry(28, 28),
    new THREE.MeshStandardMaterial({color: "#1a2d3c", roughness: 0.9}),
  );
  floor.rotation.x = -Math.PI / 2;
  floor.position.y = -0.14;
  scene.add(floor);

  const platforms: any[] = [];
  for (let i = 0; i < 5; i += 1) {
    const platform = new THREE.Mesh(
      new THREE.BoxGeometry(1.0, 0.48, 1.2),
      new THREE.MeshStandardMaterial({
        color: ["#54758b", "#648697", "#7c9a9c", "#c09c69", "#e9c57e"][i],
        roughness: 0.56, metalness: 0.12,
      }),
    );
    platform.position.set(-2.1 + i * 1.03, 0.18 + i * 0.48, 1.1 - i * 0.58);
    platform.scale.y = 0.01;
    scene.add(platform);
    platforms.push(platform);
  }
  const beacon = new THREE.Mesh(
    new THREE.TorusGeometry(0.56, 0.065, 12, 60),
    new THREE.MeshStandardMaterial({color: "#f5d391", emissive: "#d99842", emissiveIntensity: 1.2}),
  );
  beacon.position.set(3.3, 3.25, -2.0);
  scene.add(beacon);
  return {
    scene,
    camera,
    update: (time: number, progress = 0.1) => {
      platforms.forEach((platform, index) => {
        const reveal = smooth((clamp01(progress) * 5 - index) / 1.2);
        platform.scale.y = Math.max(0.01, reveal);
      });
      beacon.rotation.z = Math.sin(time * 1.2) * 0.08;
      camera.position.x = 5.4 + Math.sin(time * 0.08) * 0.28;
      camera.lookAt(0, 1.0, 0);
    },
  };
}


type BlueprintRuntimeObject = {
  plinth: any;
  halo: any;
  baseScale: number;
  id: string;
  data: any;
  group: any;
  x: number;
  y: number;
  z: number;
  materials: any[];
};

const BLUEPRINT_COLORS: Record<string, string> = {
  teal: "#52c6c2", blue: "#5489c4", amber: "#e7b66b",
  coral: "#df7968", silver: "#b9c7cf", white: "#f0eee6",
  green: "#76b88b", red: "#d9574c",
};

function makeBlueprintAsset(kind: string, customParts: any[] = []): any {
  const root = new THREE.Group();
  const material = (color: string, metalness = 0.22, roughness = 0.42) =>
    new THREE.MeshStandardMaterial({
      color, metalness, roughness,
      emissive: color, emissiveIntensity: 0.035,
    });
  const add = (
    geometry: any,
    color: string,
    position: [number, number, number] = [0, 0, 0],
    scale: [number, number, number] = [1, 1, 1],
    rotation: [number, number, number] = [0, 0, 0],
  ) => {
    const mesh = new THREE.Mesh(geometry, material(color));
    mesh.position.set(...position);
    mesh.scale.set(...scale);
    mesh.rotation.set(...rotation);
    root.add(mesh);
    return mesh;
  };
  const box = (color: string, p: [number, number, number], s: [number, number, number], r: [number, number, number] = [0, 0, 0]) =>
    add(new THREE.BoxGeometry(1, 1, 1), color, p, s, r);
  const sphere = (color: string, p: [number, number, number], s: [number, number, number]) =>
    add(new THREE.SphereGeometry(1, 24, 18), color, p, s);
  const cylinder = (color: string, p: [number, number, number], s: [number, number, number], r: [number, number, number] = [0, 0, 0]) =>
    add(new THREE.CylinderGeometry(0.5, 0.5, 1, 28), color, p, s, r);
  const cone = (color: string, p: [number, number, number], s: [number, number, number], r: [number, number, number] = [0, 0, 0]) =>
    add(new THREE.ConeGeometry(0.5, 1, 28), color, p, s, r);
  const torus = (color: string, p: [number, number, number], s: [number, number, number] = [1, 1, 1], r: [number, number, number] = [0, 0, 0]) =>
    add(new THREE.TorusGeometry(0.5, 0.045, 10, 48), color, p, s, r);

  switch (kind) {
    case "person": {
      const torso = new THREE.Mesh(
        new THREE.CapsuleGeometry(0.34, 0.85, 5, 10),
        material("#527e91"),
      );
      torso.position.y = -0.12;
      root.add(torso);
      const head = new THREE.Mesh(
        new THREE.SphereGeometry(0.28, 24, 18),
        material("#d4a27f"),
      );
      head.position.y = 0.78;
      root.add(head);
      for (const side of [-1, 1]) {
        const arm = new THREE.Mesh(
          new THREE.CapsuleGeometry(0.09, 0.62, 4, 8),
          material("#527e91"),
        );
        arm.position.set(side * 0.48, 0.0, 0);
        arm.rotation.z = side * -0.28;
        root.add(arm);
        const leg = new THREE.Mesh(
          new THREE.CapsuleGeometry(0.11, 0.66, 4, 8),
          material("#283e50"),
        );
        leg.position.set(side * 0.18, -0.9, 0);
        leg.rotation.z = side * -0.06;
        root.add(leg);
      }
      break;
    }
    case "phone":
      box("#293849", [0, 0, 0], [1.18, 2.15, 0.17]);
      box("#102b3b", [0, 0.02, 0.095], [1.02, 1.88, 0.025]);
      box("#74c8c7", [0, 0.58, 0.115], [0.72, 0.055, 0.02]);
      box("#4c90b9", [0, 0.34, 0.115], [0.58, 0.045, 0.02]);
      sphere("#d7e5e8", [0, -0.82, 0.12], [0.07, 0.07, 0.025]);
      break;
    case "laptop":
      box("#aab9c2", [0, -0.35, 0], [2.3, 0.13, 1.5]);
      box("#263847", [0, 0.48, -0.62], [2.16, 1.55, 0.12], [-0.12, 0, 0]);
      box("#24627a", [0, 0.49, -0.545], [1.92, 1.3, 0.018], [-0.12, 0, 0]);
      box("#d1d9d7", [0, -0.265, 0.05], [0.75, 0.025, 0.54]);
      break;
    case "book":
      box("#6e3e35", [0, 0, 0], [1.65, 0.18, 2.1]);
      box("#e7ddc7", [0.03, 0.105, 0], [1.5, 0.045, 1.95]);
      box("#9d5546", [-0.81, 0, 0], [0.09, 0.23, 2.1]);
      for (let i = 0; i < 4; i += 1) box("#9a9d98", [0.05, 0.14, -0.62 + i * 0.37], [0.95 - i * 0.1, 0.012, 0.025]);
      break;
    case "clock": {
      cylinder("#31495a", [0, 0, 0], [1.55, 0.16, 1.55], [Math.PI / 2, 0, 0]);
      torus("#d9b978", [0, 0, 0.1], [1.48, 1.48, 1]);
      torus("#91b8bd", [0, 0, 0.1], [1.28, 1.28, 1]);
      sphere("#e4d4b2", [0, 0, 0.17], [0.1, 0.1, 0.06]);
      box("#f1e6c9", [0, 0.31, 0.2], [0.075, 0.58, 0.045]);
      box("#e1b16e", [0.2, -0.13, 0.21], [0.46, 0.065, 0.045], [0, 0, -0.58]);
      for (let i = 0; i < 12; i += 1) {
        const angle = (i / 12) * Math.PI * 2;
        sphere("#f1e6c9", [Math.sin(angle) * 0.62, Math.cos(angle) * 0.62, 0.17],
          [0.055, 0.055, 0.04]);
      }
      break;
    }
    case "car":
      box("#477e96", [0, 0.03, 0], [2.6, 0.62, 1.15]);
      box("#86b5c0", [0, 0.55, -0.08], [1.35, 0.62, 0.92]);
      box("#203d50", [0, 0.55, 0.405], [1.1, 0.42, 0.025]);
      for (const x of [-0.82, 0.82]) for (const z of [-0.43, 0.43]) {
        cylinder("#151e27", [x, -0.34, z], [0.55, 0.17, 0.55], [0, 0, Math.PI / 2]);
        cylinder("#9cabb0", [x, -0.34, z + 0.015], [0.23, 0.18, 0.23], [0, 0, Math.PI / 2]);
      }
      break;
    case "trailer": {
      // Freight trailer: a long cargo box, underframe, landing gear and tandem wheels.
      box("#c6d0d2", [0, 0.38, 0], [2.95, 1.45, 1.3]);
      box("#8d9fa5", [0, -0.43, 0], [3.05, 0.14, 1.34]);
      box("#e2e6e4", [0, 0.38, 0.66], [2.78, 1.25, 0.035]);
      box("#aebdc1", [0, 1.12, 0], [3.0, 0.09, 1.34]);
      for (const x of [0.72, 1.12]) for (const z of [-0.56, 0.56]) {
        cylinder("#17232b", [x, -0.7, z], [0.48, 0.18, 0.48], [0, 0, Math.PI / 2]);
        cylinder("#9aa8ab", [x, -0.7, z + 0.02], [0.2, 0.19, 0.2], [0, 0, Math.PI / 2]);
      }
      box("#6d7d83", [-1.18, -0.67, 0], [0.1, 0.48, 0.1]);
      break;
    }
    case "truck": {
      // A tractor unit plus a box trailer, shown as one recognizable vehicle.
      box("#c6d0d2", [0.62, 0.35, 0], [2.15, 1.35, 1.22]);
      box("#477e96", [-1.0, 0.02, 0], [1.0, 0.72, 1.18]);
      box("#86b5c0", [-1.13, 0.58, -0.04], [0.78, 0.75, 1.0]);
      box("#203d50", [-1.13, 0.6, 0.48], [0.64, 0.5, 0.025]);
      for (const x of [-1.18, -0.62, 0.72, 1.12]) for (const z of [-0.53, 0.53]) {
        cylinder("#17232b", [x, -0.48, z], [0.42, 0.17, 0.42], [0, 0, Math.PI / 2]);
      }
      break;
    }
    case "tornado": {
      // Broad cloud base narrowing into a rotating funnel.
      cone("#829eaa", [0, 0.15, 0], [1.45, 2.45, 1.35], [Math.PI, 0, 0]);
      torus("#c0ccd0", [0, 1.06, 0], [1.75, 0.48, 0.85]);
      torus("#91aeb8", [0, 0.58, 0], [1.05, 0.36, 0.62]);
      torus("#6e98a8", [0, 0.12, 0], [0.62, 0.25, 0.42]);
      cylinder("#849ba6", [0, -0.78, 0], [0.16, 0.72, 0.16]);
      break;
    }
    case "wind": {
      // Flowing air is shown as several moving, translucent-looking stream rings.
      const gust = new THREE.MeshStandardMaterial({
        color: "#77b9c7", emissive: "#347f99", emissiveIntensity: 0.34,
        transparent: true, opacity: 0.78, roughness: 0.35,
      });
      for (let i = 0; i < 4; i += 1) {
        const ring = new THREE.Mesh(
          new THREE.TorusGeometry(0.5, 0.045, 10, 48),
          gust.clone(),
        );
        ring.position.set((i - 1.5) * 0.16, (i - 1.5) * 0.32, 0);
        ring.scale.set(1.5 - i * 0.16, 0.7 + i * 0.12, 1);
        ring.rotation.set(0.35, 0, (i % 2 ? 1 : -1) * 0.28);
        root.add(ring);
      }
      break;
    }
    case "aircraft": {
      cylinder("#bfcbd0", [0, 0, 0], [0.38, 3.0, 0.38], [0, 0, Math.PI / 2]);
      box("#c8d4d6", [0, 0, 0], [3.2, 0.12, 0.62]);
      box("#92aab3", [-1.12, 0, 0], [0.72, 0.1, 0.3]);
      cone("#d3dadd", [1.55, 0, 0], [0.42, 0.58, 0.42], [0, 0, -Math.PI / 2]);
      break;
    }
    case "house":
      box("#c18e66", [0, 0, 0], [1.8, 1.45, 1.45]);
      cone("#813f38", [0, 1.02, 0], [1.55, 1.25, 1.3]);
      box("#24495a", [0, -0.05, 0.74], [0.42, 0.82, 0.045]);
      box("#f1cf8b", [-0.55, 0.35, 0.75], [0.34, 0.34, 0.04]);
      box("#f1cf8b", [0.55, 0.35, 0.75], [0.34, 0.34, 0.04]);
      break;
    case "building":
      box("#728b99", [0, 0.15, 0], [1.55, 2.35, 1.35]);
      for (let row = 0; row < 4; row += 1) for (let col = 0; col < 3; col += 1) {
        box("#f0c77b", [-0.48 + col * 0.48, -0.68 + row * 0.5, 0.69], [0.22, 0.25, 0.025]);
      }
      break;
    case "tree":
      cylinder("#85583d", [0, -0.05, 0], [0.32, 1.5, 0.32]);
      cone("#4e9b79", [0, 0.82, 0], [1.65, 1.65, 1.5]);
      cone("#70ad83", [0, 1.48, 0], [1.22, 1.45, 1.14]);
      break;
    case "plant":
      cylinder("#b86f52", [0, -0.6, 0], [1.0, 0.62, 1.0]);
      cylinder("#55a17b", [0, 0.12, 0], [0.12, 1.55, 0.12]);
      sphere("#63b787", [-0.48, 0.42, 0], [0.62, 0.18, 0.3]);
      sphere("#78c793", [0.48, 0.78, 0], [0.62, 0.18, 0.3]);
      sphere("#4f9f7c", [-0.32, 1.1, 0], [0.5, 0.16, 0.25]);
      break;
    case "brain":
      sphere("#d58d88", [-0.42, 0.15, 0], [0.68, 0.82, 0.56]);
      sphere("#e3a19a", [0.42, 0.15, 0], [0.68, 0.82, 0.56]);
      sphere("#b97878", [0, -0.58, -0.04], [0.33, 0.42, 0.32]);
      for (let i = 0; i < 3; i += 1) torus("#f0c1ae", [-0.47 + i * 0.47, 0.2, 0.48], [0.22, 0.34, 0.18], [0, 0, i % 2 ? -0.5 : 0.5]);
      break;
    case "cell":
      sphere("#77b7ae", [0, 0, 0], [1.2, 1.15, 0.9]);
      sphere("#c77b87", [0.12, 0.08, 0.5], [0.43, 0.42, 0.3]);
      for (let i = 0; i < 8; i += 1) {
        const angle = i * Math.PI / 4;
        sphere("#e8c47f", [Math.cos(angle) * 0.72, Math.sin(angle) * 0.62, 0.43], [0.11, 0.11, 0.11]);
      }
      break;
    case "molecule":
      sphere("#d18b68", [0, 0, 0], [0.45, 0.45, 0.45]);
      for (let i = 0; i < 4; i += 1) {
        const angle = i * Math.PI / 2;
        const x = Math.cos(angle) * 0.9, y = Math.sin(angle) * 0.9;
        cylinder("#b5c5ca", [x * 0.48, y * 0.48, 0], [0.72, 0.09, 0.09], [0, 0, angle]);
        sphere(i % 2 ? "#65a9c1" : "#d9b36d", [x, y, 0], [0.3, 0.3, 0.3]);
      }
      break;
    case "atom":
      sphere("#e4b76f", [0, 0, 0], [0.48, 0.48, 0.48]);
      torus("#68a9c3", [0, 0, 0], [1.65, 0.72, 1], [0.2, 0, 0.6]);
      torus("#68a9c3", [0, 0, 0], [1.65, 0.72, 1], [-0.2, 0, -0.6]);
      sphere("#dce8e8", [0.85, 0.05, 0], [0.15, 0.15, 0.15]);
      sphere("#dce8e8", [-0.85, -0.05, 0], [0.15, 0.15, 0.15]);
      break;
    case "coin":
      cylinder("#c89a4f", [0, 0, 0], [1.55, 0.19, 1.55], [Math.PI / 2, 0, 0]);
      torus("#f0cf85", [0, 0, 0.12], [1.15, 1.15, 1], [0, 0, 0]);
      sphere("#efd18c", [0, 0, 0.1], [0.24, 0.24, 0.07]);
      break;
    case "rocket":
      cylinder("#c6d0d0", [0, 0, 0], [0.72, 1.8, 0.72]);
      cone("#d87860", [0, 1.0, 0], [0.72, 0.85, 0.72]);
      cone("#e9b66c", [0, -1.05, 0], [0.36, 0.75, 0.36], [Math.PI, 0, 0]);
      for (const side of [-1, 1]) box("#d87860", [side * 0.53, -0.55, 0], [0.42, 0.72, 0.12], [0, 0, side * -0.28]);
      sphere("#4c95ae", [0, 0.14, 0.37], [0.2, 0.2, 0.08]);
      break;
    case "guitar": {
      // A recognisable two-bout guitar body, kept above the scene floor.
      sphere("#995737", [0, -0.36, 0], [0.76, 0.58, 0.28]);
      sphere("#a9663e", [0, 0.12, 0], [0.56, 0.5, 0.26]);
      box("#493329", [0, 1.28, 0], [0.19, 2.05, 0.13]);
      box("#68442e", [0, 2.43, 0], [0.38, 0.48, 0.16]);
      torus("#e0c99a", [0, 0.05, 0.285], [0.22, 0.22, 0.07]);
      box("#533b2e", [0, -0.58, 0.29], [0.34, 0.09, 0.035]);
      for (let i = 0; i < 6; i += 1) {
        const x = -0.075 + i * 0.03;
        box("#e4e2d8", [x, 0.83, 0.17], [0.012, 2.05, 0.012]);
        sphere("#d6b77a", [x * 2.2, 2.48 + (i % 2) * 0.09, 0], [0.045, 0.045, 0.06]);
      }
      break;
    }
    case "globe":
      sphere("#2e7e9b", [0, 0, 0], [1.15, 1.15, 1.15]);
      torus("#e1c68c", [0, 0, 0], [1.5, 1.5, 1], [Math.PI / 2.8, 0, 0.24]);
      torus("#d5e2e5", [0, 0, 0], [1.48, 1.48, 1], [0, 0, 0]);
      break;
    case "bottle":
      cylinder("#5ca6a0", [0, -0.12, 0], [0.9, 1.45, 0.9]);
      cylinder("#5ca6a0", [0, 0.78, 0], [0.38, 0.48, 0.38]);
      cylinder("#d8c49c", [0, 1.08, 0], [0.42, 0.16, 0.42]);
      break;
    case "battery":
      cylinder("#587c8c", [0, 0, 0], [1.05, 1.75, 1.05]);
      cylinder("#d6b56f", [0, 0.95, 0], [0.34, 0.18, 0.34]);
      for (let i = 0; i < 3; i += 1) box("#8fc5a7", [0, -0.45 + i * 0.42, 0.54], [0.68, 0.18, 0.05]);
      break;
    case "sun":
      sphere("#efb95f", [0, 0, 0], [1.05, 1.05, 1.05]);
      torus("#f6d38a", [0, 0, 0], [1.42, 1.42, 1]);
      for (let i = 0; i < 12; i += 1) {
        const angle = (i / 12) * Math.PI * 2;
        box("#e8ac55", [Math.sin(angle) * 1.35, Math.cos(angle) * 1.35, 0],
          [0.13, 0.42, 0.12], [0, 0, -angle]);
      }
      break;
    case "bed":
      box("#5d4650", [0, -0.42, 0], [2.2, 0.28, 1.55]);
      box("#d5d8d2", [0, -0.12, 0], [2.1, 0.3, 1.48]);
      box("#8f6a58", [-0.96, 0.48, -0.02], [0.16, 1.35, 1.58]);
      box("#efe5d1", [-0.52, 0.12, 0.42], [0.68, 0.22, 0.46]);
      box("#6d8b9a", [0.42, 0.05, -0.12], [1.0, 0.16, 1.18]);
      break;
    case "gear":
      root.add(makeGear(0.95, "#65aeb0"));
      break;
    case "custom":
      customParts.forEach((part) => {
        const color = BLUEPRINT_COLORS[part.color] || BLUEPRINT_COLORS.teal;
        const position = part.position as [number, number, number];
        const scale = part.scale as [number, number, number];
        switch (part.shape) {
          case "sphere": add(new THREE.SphereGeometry(1, 20, 14), color, position, scale); break;
          case "cylinder": add(new THREE.CylinderGeometry(0.5, 0.5, 1, 24), color, position, scale); break;
          case "cone": add(new THREE.ConeGeometry(0.5, 1, 24), color, position, scale); break;
          case "torus": add(new THREE.TorusGeometry(0.5, 0.09, 10, 32), color, position, scale); break;
          default: add(new THREE.BoxGeometry(1, 1, 1), color, position, scale);
        }
      });
      break;
    default:
      if (kind === "sphere") sphere("#62aab0", [0, 0, 0], [1, 1, 1]);
      else if (kind === "cylinder") cylinder("#7096a6", [0, 0, 0], [1, 1.5, 1]);
      else if (kind === "cone") cone("#c59c68", [0, 0, 0], [1.2, 1.8, 1.2]);
      else if (kind === "ring") torus("#d3b36f", [0, 0, 0], [1.55, 1.55, 1]);
      else box("#638d9a", [0, 0, 0], [1.35, 1.35, 1.35]);
  }
  return root;
}

function makeVisualBlueprintScene(
  width: number,
  height: number,
  sceneData: Record<string, any>,
  treatment: string,
): ConceptSceneBundle {
  const noir = treatment === "noir";
  const scene = new THREE.Scene();
  scene.background = new THREE.Color(noir ? "#0b111c" : "#101c29");
  scene.fog = new THREE.FogExp2(scene.background as any, 0.026);
  const camera = new THREE.PerspectiveCamera(36, width / height, 0.1, 100);
  camera.position.set(0.3, 5.4, 14.2);
  camera.lookAt(0, 1.0, 0);
  addLighting(scene, noir);

  const floor = new THREE.Mesh(
    new THREE.PlaneGeometry(34, 34),
    new THREE.MeshStandardMaterial({color: noir ? "#121c2b" : "#172938", roughness: 0.92}),
  );
  floor.rotation.x = -Math.PI / 2;
  floor.position.y = -0.22;
  scene.add(floor);
  const grid = new THREE.GridHelper(26, 26, noir ? "#4d3941" : "#365567", "#1c3545");
  grid.position.y = -0.2;
  (Array.isArray(grid.material) ? grid.material : [grid.material]).forEach((mat: any) => {
    mat.transparent = true;
    mat.opacity = 0.16;
  });
  scene.add(grid);

  const visual = sceneData.visual_scene || {};
  const objects: BlueprintRuntimeObject[] = [];
  const occupied = new Set<number>();
  const objectCount = Math.min(4, (visual.objects || []).length);
  const portrait = width < height;
  const defaultX = portrait
    ? objectCount <= 1 ? [0]
      : objectCount === 2 ? [-1.52, 1.52]
        : objectCount === 3 ? [-2.0, 0, 2.0]
          : [-2.35, -0.78, 0.78, 2.35]
    : [-3.35, -1.1, 1.1, 3.35];
  const sideX: Record<string, number> = portrait
    ? {left: defaultX[0], center: 0, right: defaultX[defaultX.length - 1]}
    : {left: -3.25, center: 0, right: 3.25};
  (visual.objects || []).slice(0, 4).forEach((data: any, index: number) => {
    let x = sideX[data.side] ?? defaultX[index];
    if (occupied.has(Math.round(x * 10))) x = defaultX[index];
    occupied.add(Math.round(x * 10));
    const z = 0;
    // One shared floor and a soft contact shadow replace the repeated circular
    // display plinths that made every unrelated subject look like a product list.
    const shadow = new THREE.Mesh(
      new THREE.CircleGeometry(1.05, 48),
      new THREE.MeshBasicMaterial({color: "#000000", transparent: true, opacity: 0.28, depthWrite: false}),
    );
    shadow.rotation.x = -Math.PI / 2;
    shadow.position.set(x, -0.205, z);
    scene.add(shadow);

    const group = makeBlueprintAsset(String(data.kind || "box"), data.parts || []);
    const bounds = new THREE.Box3().setFromObject(group);
    const size = new THREE.Vector3();
    bounds.getSize(size);
    const largest = Math.max(size.x, size.y, size.z, 0.01);
    const targetSize = portrait ? (objectCount <= 2 ? 2.65 : 2.2) : 3.0;
    const objectScale = targetSize / largest;
    group.scale.setScalar(objectScale);
    group.position.set(x, -bounds.min.y * objectScale - 0.17, z);
    group.scale.multiplyScalar(0.01);
    scene.add(group);
    const materials: any[] = [];
    group.traverse((child: any) => {
      if (child.isMesh && child.material) materials.push(child.material);
    });
    // Reveal from a near-zero scale, but keep the object rooted at floor level.
    objects.push({id: String(data.id), data, group, x, y: group.position.y, z, materials,
      plinth: shadow, halo: shadow, baseScale: objectScale});
  });

  const byId = new Map(objects.map((entry) => [entry.id, entry]));
  const connections = (visual.connections || []).map((link: any) => {
    const from = byId.get(String(link.from)), to = byId.get(String(link.to));
    if (!from || !to) return null;
    const start = new THREE.Vector3(from.x, 1.05, 0);
    const finish = new THREE.Vector3(to.x, 1.05, 0);
    const midpoint = start.clone().lerp(finish, 0.5).add(new THREE.Vector3(0, 1.05, -0.25));
    const curve = new THREE.CatmullRomCurve3([start, midpoint, finish]);
    const color = link.relation === "blocks" ? "#d76a5e"
      : link.relation === "compares" ? "#c5b6a0"
        : noir ? "#e08764" : "#e2bd73";
    const line = new THREE.Mesh(
      new THREE.TubeGeometry(curve, 48, 0.034, 8, false),
      new THREE.MeshStandardMaterial({color, emissive: color, emissiveIntensity: 0.48,
        transparent: true, opacity: 0.72}),
    );
    scene.add(line);
    const marker = new THREE.Mesh(
      new THREE.SphereGeometry(0.11, 14, 10),
      new THREE.MeshBasicMaterial({color}),
    );
    scene.add(marker);
    return {from, to, curve, line, marker};
  }).filter(Boolean) as Array<any>;

  const actions = (visual.actions || []).map((action: any) => ({
    ...action, object: byId.get(String(action.target)),
  })).filter((action: any) => action.object);

  return {
    scene,
    camera,
    update: (time: number, progress = 0.1, clipTime = 0) => {
      const reveal = new Map<string, number>();
      const firstAt = objects.length
        ? Math.min(...objects.map((entry) => Number(entry.data.at || 0)))
        : Number.POSITIVE_INFINITY;
      objects.forEach((entry, index) => {
        const at = Number(entry.data.at || 0);
        // The first object is present on frame one; later objects retain staggered reveals.
        const show = at <= firstAt ? 1 : smooth((clipTime - at) / 0.75);
        entry.group.visible = show > 0.01;
        entry.plinth.visible = show > 0.01;
        reveal.set(entry.id, show);
        const action = actions.find((item: any) => item.object === entry && clipTime >= Number(item.at) &&
          ["grow", "shrink", "pulse", "split", "move_forward", "rise", "rotate", "transform"].includes(item.action));
        let scale = entry.baseScale * Math.max(0.01, show);
        entry.group.position.set(entry.x, entry.y + (action?.action === "rise" ? smooth((clipTime - action.at) / 0.8) * 0.7 : 0),
          entry.z + (action?.action === "move_forward" ? smooth((clipTime - action.at) / 0.8) * 0.7 : 0));
        if (action?.action === "grow") scale *= 1 + 0.34 * smooth((clipTime - action.at) / 0.8);
        if (action?.action === "shrink") scale *= 1 - 0.28 * smooth((clipTime - action.at) / 0.8);
        if (action?.action === "pulse") scale *= 1 + 0.075 * Math.sin(Math.max(0, clipTime - action.at) * 6);
        if (action?.action === "split") entry.group.position.x = entry.x + (index % 2 ? 0.55 : -0.55) * smooth((clipTime - action.at) / 0.9);
        entry.group.scale.setScalar(Math.max(0.01, scale));
        entry.group.rotation.y = action?.action === "rotate"
          ? Math.max(0, clipTime - action.at) * 0.72
          : entry.data.kind === "tornado" || entry.data.kind === "wind"
            ? time * (entry.data.kind === "tornado" ? 0.38 : 0.22)
            : Math.sin(time * 0.24 + index) * 0.035;
        if (action?.action === "transform") entry.group.rotation.x = smooth((clipTime - action.at) / 0.8) * 0.55;
        entry.materials.forEach((mat: any) => {
          if ("emissiveIntensity" in mat) {
            const activeAction = actions.find((item: any) => item.object === entry &&
              ["activate", "reveal", "transform", "connect", "block"].includes(item.action) &&
              clipTime >= Number(item.at));
            if (mat.emissive && typeof mat.emissive.set === "function") {
              mat.emissive.set(activeAction?.action === "block" ? "#df514b" : mat.color);
            }
            mat.emissiveIntensity = activeAction
              ? 0.22 + 0.55 * (0.5 + 0.5 * Math.sin(time * 2.1))
              : 0.035;
          }
        });
      });
      connections.forEach((link) => {
        const visible = Math.min(reveal.get(link.from.id) || 0, reveal.get(link.to.id) || 0);
        link.line.material.opacity = visible * 0.72;
        link.line.visible = visible > 0.12;
        link.marker.visible = visible > 0.35;
        const travel = ((clipTime * 0.24) % 1 + 1) % 1;
        link.marker.position.copy(link.curve.getPointAt(travel));
      });
      camera.position.x = 0.3 + Math.sin(time * 0.07) * 0.18;
      camera.position.z = 14.2 - clamp01(progress) * 0.45;
      camera.lookAt(0, 1.0, 0);
    },
  };
}



function makeTimeComparisonScene(width: number, height: number, duration: number): ConceptSceneBundle {
  const scene = new THREE.Scene();
  scene.background = new THREE.Color("#101c29");
  scene.fog = new THREE.FogExp2("#101c29", 0.023);
  const camera = new THREE.PerspectiveCamera(36, width / height, 0.1, 100);
  camera.position.set(0.0, 0.3, 12.4);
  camera.lookAt(0, 0.2, 0);
  addLighting(scene, true);

  // These clock faces are vertical. A floor plane in front of the lower clock
  // clipped its bottom half, so this scene uses a clean atmospheric backdrop.
  const clockFace = (radius: number, x: number, y: number, accent: string) => {
    const group = new THREE.Group();
    group.position.set(x, y, 0.45);
    const face = new THREE.Mesh(
      new THREE.CircleGeometry(radius, 64),
      new THREE.MeshStandardMaterial({color: "#1a2a39", roughness: 0.34, metalness: 0.26}),
    );
    group.add(face);
    const rim = new THREE.Mesh(
      new THREE.TorusGeometry(radius * 1.02, radius * 0.075, 14, 72),
      new THREE.MeshStandardMaterial({color: accent, metalness: 0.62, roughness: 0.24,
        emissive: accent, emissiveIntensity: 0.18}),
    );
    group.add(rim);
    const inner = new THREE.Mesh(
      new THREE.TorusGeometry(radius * 0.83, radius * 0.014, 8, 64),
      new THREE.MeshBasicMaterial({color: "#d9e1df", transparent: true, opacity: 0.35}),
    );
    inner.position.z = 0.025;
    group.add(inner);
    for (let i = 0; i < 12; i += 1) {
      const angle = (i / 12) * Math.PI * 2;
      const tick = new THREE.Mesh(
        new THREE.BoxGeometry(radius * (i % 3 === 0 ? 0.075 : 0.035), radius * (i % 3 === 0 ? 0.16 : 0.09), 0.035),
        new THREE.MeshStandardMaterial({color: i % 3 === 0 ? accent : "#d7ddd8"}),
      );
      tick.position.set(Math.sin(angle) * radius * 0.78, Math.cos(angle) * radius * 0.78, 0.07);
      tick.rotation.z = -angle;
      group.add(tick);
    }
    const hourHand = new THREE.Group();
    const hour = new THREE.Mesh(
      new THREE.BoxGeometry(radius * 0.075, radius * 0.48, 0.055),
      new THREE.MeshStandardMaterial({color: "#f0e6d1"}),
    );
    hour.position.y = radius * 0.22;
    hourHand.add(hour);
    hourHand.position.z = 0.11;
    group.add(hourHand);
    const minuteHand = new THREE.Group();
    const minute = new THREE.Mesh(
      new THREE.BoxGeometry(radius * 0.045, radius * 0.68, 0.045),
      new THREE.MeshStandardMaterial({color: accent, emissive: accent, emissiveIntensity: 0.35}),
    );
    minute.position.y = radius * 0.31;
    minuteHand.add(minute);
    minuteHand.position.z = 0.14;
    group.add(minuteHand);
    const pin = new THREE.Mesh(
      new THREE.SphereGeometry(radius * 0.075, 16, 12),
      new THREE.MeshStandardMaterial({color: "#f8e6be", metalness: 0.35}),
    );
    pin.position.z = 0.18;
    group.add(pin);
    scene.add(group);
    return {group, hourHand, minuteHand, radius, x};
  };

  const decade = clockFace(1.22, 0, 1.0, "#c49b64");
  const hours = clockFace(0.94, 0, -1.5, "#64c8c1");

  // Ten physical calendar leaves orbit the decade clock. They turn and peel away
  // quickly, making the lost years visible instead of just showing a clock icon.
  const calendarLeaves: any[] = [];
  for (let i = 0; i < 10; i += 1) {
    const angle = (i / 10) * Math.PI * 2;
    const page = new THREE.Group();
    const card = new THREE.Mesh(
      new THREE.BoxGeometry(0.38, 0.48, 0.055),
      new THREE.MeshStandardMaterial({color: i % 2 ? "#9c7660" : "#c49b64",
        roughness: 0.68, metalness: 0.08}),
    );
    page.add(card);
    for (let row = 0; row < 2; row += 1) {
      const line = new THREE.Mesh(
        new THREE.BoxGeometry(0.22, 0.025, 0.012),
        new THREE.MeshBasicMaterial({color: "#efe0c8"}),
      );
      line.position.set(0, -0.04 + row * 0.11, 0.036);
      page.add(line);
    }
    page.position.set(
      Math.cos(angle) * 1.55,
      1.0 + Math.sin(angle) * 1.55,
      -0.2,
    );
    page.rotation.z = angle + Math.PI / 2;
    scene.add(page);
    calendarLeaves.push({page, angle});
  }

  // The right-hand clock has twenty individually lit markers, a literal progress
  // path for the first twenty hours rather than another decorative connector.
  const hourMarkers: any[] = [];
  for (let i = 0; i < 20; i += 1) {
    const angle = -Math.PI * 0.88 + (i / 19) * Math.PI * 1.76;
    const marker = new THREE.Mesh(
      new THREE.SphereGeometry(i % 5 === 0 ? 0.085 : 0.055, 12, 10),
      new THREE.MeshStandardMaterial({color: "#536a76", emissive: "#000000", roughness: 0.34}),
    );
    marker.position.set(
      Math.cos(angle) * 1.12,
      -1.5 + Math.sin(angle) * 1.12,
      0.16,
    );
    scene.add(marker);
    hourMarkers.push(marker);
  }

  const transferCurve = new THREE.CatmullRomCurve3([
    new THREE.Vector3(0, -0.22, 0.24),
    new THREE.Vector3(0.24, -0.38, 0.28),
    new THREE.Vector3(0, -0.56, 0.24),
  ]);
  const transfer = new THREE.Mesh(
    new THREE.TubeGeometry(transferCurve, 32, 0.035, 8, false),
    new THREE.MeshBasicMaterial({color: "#dfbd7d", transparent: true, opacity: 0.68}),
  );
  scene.add(transfer);
  const pulse = new THREE.Mesh(
    new THREE.SphereGeometry(0.11, 16, 12),
    new THREE.MeshStandardMaterial({color: "#fff0bd", emissive: "#edb75f", emissiveIntensity: 1.2}),
  );
  scene.add(pulse);

  return {
    scene,
    camera,
    update: (time: number) => {
      const p = smooth(clamp01(time / Math.max(1, duration)));
      decade.hourHand.rotation.z = -time * 1.35;
      decade.minuteHand.rotation.z = -time * 5.2;
      hours.hourHand.rotation.z = -p * Math.PI * 1.8;
      hours.minuteHand.rotation.z = -p * Math.PI * 3.5;
      calendarLeaves.forEach(({page, angle}, index) => {
        const orbit = angle + time * (0.55 + index * 0.004);
        page.rotation.z = angle + Math.PI / 2 + time * (0.8 + index * 0.015);
        page.position.x = Math.cos(orbit) * (1.62 + p * 0.18);
        page.position.y = 1.0 + Math.sin(orbit) * (1.55 + p * 0.18);
        page.scale.setScalar(Math.max(0.42, 1 - p * 0.5));
      });
      hourMarkers.forEach((marker, index) => {
        const active = index < Math.ceil(p * hourMarkers.length);
        const mat = marker.material as any;
        mat.color.set(active ? "#e6c27d" : "#536a76");
        mat.emissive.set(active ? "#a96b32" : "#000000");
        mat.emissiveIntensity = active ? 0.7 + 0.15 * Math.sin(time * 4 + index) : 0;
      });
      pulse.position.copy(transferCurve.getPointAt((time * 0.4) % 1));
      decade.group.scale.setScalar(1 - p * 0.12);
      hours.group.scale.setScalar(1 + p * 0.13);
      camera.position.x = 0.25 + Math.sin(time * 0.13) * 0.14;
      camera.lookAt(0, 0.2, 0);
    },
  };
}

function makeWebsiteBuildScene(width: number, height: number, duration: number): ConceptSceneBundle {
  const scene = new THREE.Scene();
  scene.background = new THREE.Color("#101b29");
  scene.fog = new THREE.FogExp2("#101b29", 0.025);
  const camera = new THREE.PerspectiveCamera(35, width / height, 0.1, 100);
  camera.position.set(0.15, 2.05, 14.3);
  camera.lookAt(0, 0.25, 0);
  addLighting(scene, true);

  const floor = new THREE.Mesh(
    new THREE.PlaneGeometry(30, 30),
    new THREE.MeshStandardMaterial({color: "#172635", roughness: 0.9}),
  );
  floor.rotation.x = -Math.PI / 2;
  floor.position.y = -1.55;
  scene.add(floor);

  const laptop = new THREE.Group();
  laptop.position.y = 0.0;
  scene.add(laptop);
  const screenFrame = new THREE.Mesh(
    new THREE.BoxGeometry(4.55, 3.12, 0.18),
    new THREE.MeshStandardMaterial({color: "#9baeb6", metalness: 0.72, roughness: 0.28}),
  );
  screenFrame.position.set(0, 0.15, -0.82);
  laptop.add(screenFrame);
  const screen = new THREE.Mesh(
    new THREE.BoxGeometry(4.34, 2.91, 0.035),
    new THREE.MeshBasicMaterial({color: "#0a1b2a"}),
  );
  screen.position.set(0, 0.15, -0.715);
  laptop.add(screen);

  const browser = new THREE.Group();
  const browserBar = new THREE.Mesh(
    new THREE.BoxGeometry(4.28, 0.24, 0.025),
    new THREE.MeshBasicMaterial({color: "#1d3446"}),
  );
  browserBar.position.set(0, 1.48, -0.68);
  browser.add(browserBar);
  for (let i = 0; i < 3; i += 1) {
    const dot = new THREE.Mesh(
      new THREE.SphereGeometry(0.035, 10, 8),
      new THREE.MeshBasicMaterial({color: ["#d87860", "#d9b56f", "#69b9a9"][i]}),
    );
    dot.position.set(-1.98 + i * 0.13, 1.48, -0.655);
    browser.add(dot);
  }
  const address = new THREE.Mesh(
    new THREE.BoxGeometry(2.35, 0.07, 0.02),
    new THREE.MeshBasicMaterial({color: "#526b7c"}),
  );
  address.position.set(0.28, 1.48, -0.65);
  browser.add(address);
  laptop.add(browser);

  // The site is built as a sequence of actual page regions, not a blank blue
  // laptop screen: navigation, hero copy, feature image, CTA, cards and footer.
  const revealGroups: Array<{group: any; at: number}> = [];
  const makePageGroup = (at: number) => {
    const group = new THREE.Group();
    laptop.add(group);
    revealGroups.push({group, at});
    return group;
  };
  const panel = (parent: any, w: number, h: number, color: string, x: number, y: number, z = -0.645) => {
    const mesh = new THREE.Mesh(
      new THREE.BoxGeometry(w, h, 0.018),
      new THREE.MeshBasicMaterial({color}),
    );
    mesh.position.set(x, y, z);
    parent.add(mesh);
    return mesh;
  };

  const nav = makePageGroup(0.08);
  panel(nav, 0.5, 0.09, "#d4bd88", -1.72, 1.16);
  panel(nav, 0.22, 0.055, "#7d9fac", 0.82, 1.16);
  panel(nav, 0.22, 0.055, "#7d9fac", 1.18, 1.16);
  panel(nav, 0.22, 0.055, "#7d9fac", 1.54, 1.16);

  const hero = makePageGroup(0.25);
  panel(hero, 1.82, 0.20, "#e8e8dc", -1.12, 0.76);
  panel(hero, 1.42, 0.11, "#90a8b2", -1.32, 0.50);
  panel(hero, 1.22, 0.11, "#90a8b2", -1.42, 0.30);
  panel(hero, 0.82, 0.18, "#d19b61", -1.55, -0.02);
  const heroImage = panel(hero, 1.55, 1.02, "#2c667b", 1.13, 0.43);
  panel(hero, 1.28, 0.08, "#86c2b6", 1.13, 0.43);
  const heroSun = new THREE.Mesh(
    new THREE.SphereGeometry(0.25, 16, 12),
    new THREE.MeshBasicMaterial({color: "#e9c27d"}),
  );
  heroSun.position.set(1.48, 0.58, -0.615);
  hero.add(heroSun);
  const heroMount = new THREE.Mesh(
    new THREE.ConeGeometry(0.6, 0.6, 4),
    new THREE.MeshBasicMaterial({color: "#477e79"}),
  );
  heroMount.position.set(0.9, 0.04, -0.615);
  hero.add(heroMount);

  const cards = makePageGroup(0.61);
  for (let i = 0; i < 3; i += 1) {
    const x = -1.35 + i * 1.35;
    panel(cards, 1.12, 0.58, ["#244558", "#315466", "#3d5d69"][i], x, -0.66);
    panel(cards, 0.74, 0.065, "#e6d7b8", x - 0.12, -0.55);
    panel(cards, 0.84, 0.045, "#83a5b1", x - 0.04, -0.73);
    panel(cards, 0.6, 0.045, "#83a5b1", x - 0.16, -0.86);
  }

  const footer = makePageGroup(0.84);
  panel(footer, 3.9, 0.08, "#466170", 0, -1.14);

  const base = new THREE.Mesh(
    new THREE.BoxGeometry(4.85, 0.16, 2.12),
    new THREE.MeshStandardMaterial({color: "#abb8bd", metalness: 0.75, roughness: 0.3}),
  );
  base.position.set(0, -1.48, 0.1);
  laptop.add(base);
  const keyboard = new THREE.Mesh(
    new THREE.BoxGeometry(3.45, 0.025, 0.92),
    new THREE.MeshStandardMaterial({color: "#2b3946", metalness: 0.35, roughness: 0.44}),
  );
  keyboard.position.set(0, -1.37, 0.22);
  laptop.add(keyboard);
  for (let row = 0; row < 3; row += 1) for (let col = 0; col < 13; col += 1) {
    const key = new THREE.Mesh(
      new THREE.BoxGeometry(0.19, 0.025, 0.14),
      new THREE.MeshStandardMaterial({color: "#899da5", metalness: 0.16, roughness: 0.42}),
    );
    key.position.set(-1.52 + col * 0.255, -1.34, -0.12 + row * 0.27);
    laptop.add(key);
  }
  const trackpad = new THREE.Mesh(
    new THREE.BoxGeometry(0.82, 0.025, 0.48),
    new THREE.MeshStandardMaterial({color: "#657b85", metalness: 0.3, roughness: 0.4}),
  );
  trackpad.position.set(0, -1.365, 0.78);
  laptop.add(trackpad);

  // A compact radial time track accompanies the page build. It advances as
  // the website fills in, but the laptop remains the dominant subject.
  const timeRing = new THREE.Mesh(
    new THREE.TorusGeometry(0.45, 0.028, 10, 64),
    new THREE.MeshBasicMaterial({color: "#d3b16e", transparent: true, opacity: 0.5}),
  );
  timeRing.position.set(1.76, 2.1, -0.25);
  scene.add(timeRing);
  const timeDots: any[] = [];
  for (let i = 0; i < 20; i += 1) {
    const angle = (i / 20) * Math.PI * 2;
    const dot = new THREE.Mesh(
      new THREE.SphereGeometry(0.055, 10, 8),
      new THREE.MeshStandardMaterial({color: "#516977", emissive: "#000000"}),
    );
    dot.position.set(1.76 + Math.cos(angle) * 0.53, 2.1 + Math.sin(angle) * 0.53, -0.1);
    scene.add(dot);
    timeDots.push(dot);
  }

  // A cursor moves from the hero area to the CTA and then across the feature
  // blocks so the page construction has visible cause-and-effect.
  const cursor = new THREE.Mesh(
    new THREE.ConeGeometry(0.13, 0.32, 3),
    new THREE.MeshBasicMaterial({color: "#fff0c5"}),
  );
  cursor.rotation.z = -0.45;
  cursor.position.set(-1.5, 0.1, -0.48);
  scene.add(cursor);
  const clickRing = new THREE.Mesh(
    new THREE.TorusGeometry(0.18, 0.025, 8, 32),
    new THREE.MeshBasicMaterial({color: "#e5be76", transparent: true, opacity: 0.8}),
  );
  clickRing.position.set(-1.5, 0.1, -0.44);
  scene.add(clickRing);

  return {
    scene,
    camera,
    update: (time: number) => {
      const p = smooth(clamp01(time / Math.max(1, duration)));
      revealGroups.forEach(({group, at}) => {
        const show = smooth((p - at) / 0.15);
        group.scale.set(1, Math.max(0.001, show), 1);
        group.position.y = (1 - show) * -0.18;
      });
      timeDots.forEach((dot, index) => {
        const active = index < Math.ceil(p * timeDots.length);
        const mat = dot.material as any;
        mat.color.set(active ? "#e8c17a" : "#516977");
        mat.emissive.set(active ? "#a56b36" : "#000000");
        mat.emissiveIntensity = active ? 0.55 : 0;
      });
      const cursorPath = [
        new THREE.Vector3(-1.35, 0.08, -0.45),
        new THREE.Vector3(-0.95, -0.04, -0.42),
        new THREE.Vector3(1.08, 0.48, -0.42),
        new THREE.Vector3(-0.95, -0.62, -0.42),
        new THREE.Vector3(1.35, -0.65, -0.42),
      ];
      const cursorT = clamp01(p * 1.42);
      const segment = Math.min(3, Math.floor(cursorT * 4));
      const local = cursorT * 4 - segment;
      cursor.position.copy(cursorPath[segment].clone().lerp(cursorPath[segment + 1], smooth(local)));
      clickRing.position.copy(cursor.position);
      const clickPulse = 0.65 + 0.35 * Math.sin(time * 8);
      clickRing.scale.setScalar(clickPulse);
      clickRing.material.opacity = p > 0.18 ? 0.4 + 0.4 * clickPulse : 0;
      camera.position.x = 0.15 + Math.sin(time * 0.1) * 0.12;
      camera.lookAt(0, 0.35, 0);
    },
  };
}





function makeComplexityToAttainableScene(
  width: number, height: number, duration: number,
): ConceptSceneBundle {
  const scene = new THREE.Scene();
  scene.background = new THREE.Color("#111b28");
  scene.fog = new THREE.FogExp2("#111b28", 0.025);
  const camera = new THREE.PerspectiveCamera(36, width / height, 0.1, 100);
  camera.position.set(0.25, 5.9, 14.2);
  camera.lookAt(0, 1.15, 0);
  addLighting(scene, true);

  const floor = new THREE.Mesh(
    new THREE.PlaneGeometry(30, 30),
    new THREE.MeshStandardMaterial({color: "#172735", roughness: 0.92}),
  );
  floor.rotation.x = -Math.PI / 2;
  floor.position.y = -0.2;
  scene.add(floor);

  // Opening state: a tightly interlocked knot of crossing components.
  // It represents the feeling of one overwhelming task, not a literal object.
  const tangle = new THREE.Group();
  tangle.position.set(0, 1.45, 0);
  const tangleColors = ["#d17b62", "#7ca4b4", "#d6b56f", "#879c82"];
  const loops: any[] = [];
  for (let i = 0; i < 5; i += 1) {
    const color = tangleColors[i % tangleColors.length];
    const loop = new THREE.Mesh(
      new THREE.TorusGeometry(0.92 + (i % 2) * 0.13, 0.095, 12, 56),
      new THREE.MeshStandardMaterial({
        color, metalness: 0.36, roughness: 0.38,
        emissive: color, emissiveIntensity: 0.16,
      }),
    );
    loop.rotation.set(0.45 + i * 0.41, i * 0.63, i * 0.31);
    tangle.add(loop);
    loops.push(loop);
  }
  const core = new THREE.Mesh(
    new THREE.IcosahedronGeometry(0.53, 1),
    new THREE.MeshStandardMaterial({
      color: "#c38f70", metalness: 0.42, roughness: 0.33,
      emissive: "#7c473b", emissiveIntensity: 0.26,
    }),
  );
  tangle.add(core);

  const fragments: any[] = [];
  for (let i = 0; i < 18; i += 1) {
    const piece = new THREE.Mesh(
      i % 3 === 0
        ? new THREE.BoxGeometry(0.21, 0.21, 0.21)
        : new THREE.SphereGeometry(0.12, 12, 10),
      new THREE.MeshStandardMaterial({
        color: tangleColors[i % tangleColors.length],
        metalness: 0.18, roughness: 0.48,
      }),
    );
    const angle = i * 2.399;
    const radius = 0.36 + (i % 4) * 0.15;
    piece.position.set(
      Math.cos(angle) * radius,
      Math.sin(angle * 1.7) * 0.85,
      Math.sin(angle) * radius,
    );
    tangle.add(piece);
    fragments.push(piece);
  }
  scene.add(tangle);

  // The tangled form resolves into three distinct, connected work modules.
  // They share one plane and equal visual weight; there is no generic staircase.
  const finalPositions = [
    new THREE.Vector3(-1.35, 0.72, 0.05),
    new THREE.Vector3(0, 0.72, -0.28),
    new THREE.Vector3(1.35, 0.72, 0.05),
  ];
  const modules: any[] = [];
  const moduleColors = ["#65aaa9", "#d5ab69", "#8ba5c0"];
  for (let i = 0; i < 3; i += 1) {
    const group = new THREE.Group();
    const color = moduleColors[i];
    const material = new THREE.MeshStandardMaterial({
      color, metalness: 0.28, roughness: 0.4,
      emissive: color, emissiveIntensity: 0.08,
    });
    const housing = new THREE.Mesh(
      new THREE.BoxGeometry(1.08, 0.74, 0.82),
      new THREE.MeshStandardMaterial({color: "#273e4c", metalness: 0.24, roughness: 0.46}),
    );
    group.add(housing);

    if (i === 0) {
      const hub = new THREE.Mesh(new THREE.SphereGeometry(0.29, 24, 18), material);
      group.add(hub);
      for (let j = 0; j < 4; j += 1) {
        const node = new THREE.Mesh(new THREE.SphereGeometry(0.095, 12, 10), material);
        const angle = j * Math.PI / 2;
        node.position.set(Math.cos(angle) * 0.43, Math.sin(angle) * 0.22, 0.36);
        group.add(node);
      }
    } else if (i === 1) {
      const gear = new THREE.Mesh(new THREE.TorusGeometry(0.31, 0.09, 10, 32), material);
      gear.position.z = 0.43;
      group.add(gear);
      const pin = new THREE.Mesh(new THREE.CylinderGeometry(0.09, 0.09, 0.16, 16), material);
      pin.rotation.x = Math.PI / 2;
      pin.position.z = 0.44;
      group.add(pin);
    } else {
      for (let j = 0; j < 3; j += 1) {
        const block = new THREE.Mesh(
          new THREE.BoxGeometry(0.28, 0.32, 0.18), material,
        );
        block.position.set(-0.32 + j * 0.32, 0.05 + (j % 2) * 0.17, 0.39);
        group.add(block);
      }
    }

    const shadow = new THREE.Mesh(
      new THREE.CircleGeometry(0.8, 36),
      new THREE.MeshBasicMaterial({color: "#000000", transparent: true, opacity: 0.24, depthWrite: false}),
    );
    shadow.rotation.x = -Math.PI / 2;
    shadow.position.set(finalPositions[i].x, 0.015, finalPositions[i].z);
    scene.add(shadow);
    group.position.set(0, 1.45, 0);
    group.scale.setScalar(0.01);
    scene.add(group);
    modules.push({group, shadow, final: finalPositions[i]});
  }

  const connectionCurves = [
    new THREE.CatmullRomCurve3([
      new THREE.Vector3(-1.35, 0.95, 0.05),
      new THREE.Vector3(-0.7, 1.18, 0),
      new THREE.Vector3(0, 0.95, -0.28),
    ]),
    new THREE.CatmullRomCurve3([
      new THREE.Vector3(0, 0.95, -0.28),
      new THREE.Vector3(0.7, 1.18, 0),
      new THREE.Vector3(1.35, 0.95, 0.05),
    ]),
  ];
  const connectors = connectionCurves.map((curve) => {
    const mesh = new THREE.Mesh(
      new THREE.TubeGeometry(curve, 40, 0.032, 8, false),
      new THREE.MeshStandardMaterial({
        color: "#d9bd80", emissive: "#b38950", emissiveIntensity: 0.4,
        transparent: true, opacity: 0, depthWrite: false,
      }),
    );
    scene.add(mesh);
    return mesh;
  });

  const target = new THREE.Mesh(
    new THREE.TorusGeometry(0.42, 0.055, 10, 48),
    new THREE.MeshStandardMaterial({
      color: "#ebcd8c", emissive: "#c58e46", emissiveIntensity: 0.35,
    }),
  );
  target.position.set(0, 2.72, 0);
  scene.add(target);

  return {
    scene,
    camera,
    update: (time: number) => {
      const progress = smooth(clamp01(time / Math.max(1, duration)));
      const separation = smooth((progress - 0.24) / 0.58);
      tangle.scale.setScalar(Math.max(0.001, 1 - separation * 0.94));
      tangle.rotation.set(0.12 + time * 0.34, time * 0.52, 0.08 + time * 0.18);
      loops.forEach((loop, index) => {
        loop.rotation.x = 0.45 + index * 0.41 + Math.sin(time * 1.6 + index) * 0.18;
        loop.rotation.y = index * 0.63 + time * (0.8 + index * 0.07);
      });
      fragments.forEach((piece, index) => {
        const angle = index * 2.399 + time * (0.34 + (index % 3) * 0.1);
        const radius = 0.36 + (index % 4) * 0.15 + separation * (0.35 + (index % 2) * 0.16);
        piece.position.set(
          Math.cos(angle) * radius,
          Math.sin(angle * 1.7) * (0.85 - separation * 0.52),
          Math.sin(angle) * radius,
        );
      });

      modules.forEach(({group, shadow, final}, index) => {
        const delay = index * 0.13;
        const reveal = smooth((progress - 0.28 - delay) / 0.38);
        const travel = smooth((progress - 0.32 - delay) / 0.52);
        group.visible = reveal > 0.01;
        shadow.visible = reveal > 0.01;
        group.position.copy(new THREE.Vector3(0, 1.45, 0).lerp(final, travel));
        group.scale.setScalar(Math.max(0.01, reveal));
        group.rotation.y = (index - 1) * 0.09 + Math.sin(time * 0.55 + index) * 0.035;
        group.rotation.z = Math.sin(time * 0.45 + index) * 0.025;
      });
      connectors.forEach((mesh, index) => {
        (mesh.material as any).opacity = smooth((progress - 0.56 - index * 0.1) / 0.28) * 0.8;
      });
      target.rotation.z = time * 0.25;
      target.scale.setScalar(0.72 + 0.28 * separation);
      camera.position.x = Math.sin(time * 0.11) * 0.16;
      camera.position.z = 14.2 - separation * 0.4;
      camera.lookAt(0, 1.25, 0);
    },
  };
}


const GEO_TERMS = new Set([
  "airport", "border", "canal", "city", "coast", "country", "harbor",
  "island", "map", "mountain", "ocean", "port", "river", "route",
  "runway", "sea", "shipping", "strait", "terrain", "territory",
]);

export function makeConceptScene(
  width: number,
  height: number,
  sceneData: Record<string, any>,
  treatment = "cinematic",
  sceneDuration = 6,
): ConceptSceneBundle | null {
  const visualEvidence = [
    ...(Array.isArray(sceneData.visual_scene?.connections) ? sceneData.visual_scene.connections : []),
    ...(Array.isArray(sceneData.visual_scene?.actions) ? sceneData.visual_scene.actions : []),
  ].map((item: any) => item.evidence || "");
  const parts = [
    sceneData.title || "",
    sceneData.kicker || "",
    sceneData.semantic_type || "",
    ...visualEvidence,
    ...(Array.isArray(sceneData.steps) ? sceneData.steps.map((step: any) => step.text || "") : []),
    ...(Array.isArray(sceneData.nodes) ? sceneData.nodes.map((node: any) => node.text || "") : []),
  ];
  const text = parts.join(" ").toLowerCase();
  const tokens = new Set(text.match(/[a-z0-9]+/g) || []);
  const geoCount = Array.from(tokens).filter((token) => GEO_TERMS.has(token)).length;
  if (geoCount >= 2) return null;

  const visualObjects = Array.isArray(sceneData.visual_scene?.objects)
    ? sceneData.visual_scene.objects : [];
  const kinds = visualObjects.map((item: any) => String(item.kind || "").toLowerCase());
  const labels = visualObjects.map((item: any) => String(item.label || "").toLowerCase()).join(" ");
  const titleTokens = new Set((text + " " + labels).match(/[a-z0-9]+/g) || []);
  const hasWebsite = titleTokens.has("website") || titleTokens.has("webpage") ||
    titleTokens.has("site");
  const hasTimeComparison = titleTokens.has("decade") && titleTokens.has("hours") &&
    (kinds.includes("clock") || titleTokens.has("clock") || titleTokens.has("decade"));
  const hasComplexityShift = titleTokens.has("complex") && titleTokens.has("attainable");

  // Select a composed action scene before falling back to object-by-object
  // rendering. A person label beside a guitar is context, not a request to show
  // a static mannequin next to an instrument.
  // When an imperfect model plan still bundles both subjects, show the
  // earlier instrument action instead of replacing it with the later website.
  if (kinds.includes("guitar") || titleTokens.has("guitar") ||
      titleTokens.has("ukulele") || titleTokens.has("banjo") || titleTokens.has("fretboard")) {
    return makeGuitarPractice(width, height, sceneDuration);
  }
  if (kinds.includes("laptop") && hasWebsite) {
    return makeWebsiteBuildScene(width, height, sceneDuration);
  }
  if (hasComplexityShift) {
    return makeComplexityToAttainableScene(width, height, sceneDuration);
  }
  if (hasTimeComparison || (kinds.filter((kind: string) => kind === "clock").length >= 2 &&
      (titleTokens.has("decade") || titleTokens.has("hours")))) {
    return makeTimeComparisonScene(width, height, sceneDuration);
  }

  // Generic model graphs remain supported for other topics, but use grounded
  // floor contact and normalized object scale instead of isolated product plinths.
  if (sceneData.visual_scene && visualObjects.length > 0) {
    return makeVisualBlueprintScene(width, height, sceneData, treatment);
  }
  // Purpose-built visuals are fallbacks for scenes without a validated graph.
  const inactionSignal = tokens.has("inaction") ||
    (tokens.has("potential") && tokens.has("wasted") && tokens.has("action"));
  if (inactionSignal && tokens.has("incompetence")) {
    return makePotentialContrast(width, height);
  }
  if (tokens.has("guitar") || tokens.has("ukulele") || tokens.has("banjo") || tokens.has("fretboard")) {
    return makeGuitarPractice(width, height);
  }
  if (["complex", "attainable", "incompetence", "potential", "overwhelm", "overwhelming", "task",
    "competence", "skill", "learning", "learn", "mastery"].some((token) => tokens.has(token))) {
    return makeTaskBreakdown(width, height);
  }
  if (sceneData.semantic_type === "flow" || sceneData.semantic_type === "tree") {
    return makeStepJourney(width, height);
  }
  if (sceneData.semantic_type === "fill" || sceneData.semantic_type === "bars") {
    return makeStepJourney(width, height);
  }
  return makeStepJourney(width, height);
}
