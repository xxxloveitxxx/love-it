import * as THREE from "three";

export type ConceptSceneBundle = {
  scene: any;
  camera: any;
  update: (time: number, progress?: number) => void;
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

function makeGuitarPractice(width: number, height: number): ConceptSceneBundle {
  const scene = new THREE.Scene();
  scene.background = new THREE.Color("#101c29");
  scene.fog = new THREE.Fog("#101c29", 18, 42);
  const camera = new THREE.PerspectiveCamera(36, width / height, 0.1, 100);
  camera.position.set(0.15, 0.0, 20);
  camera.lookAt(0, -0.65, 0);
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
  guitar.scale.setScalar(0.84);
  guitar.position.y = -0.48;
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
  for (let i = 0; i < 4; i += 1) {
    const finger = new THREE.Mesh(new THREE.CapsuleGeometry(0.065, 0.22, 4, 8), skin);
    finger.position.set(-0.17 + i * 0.11, 0.25 + (i % 2) * 0.06, 0.06);
    finger.rotation.z = -0.2;
    hand.add(finger);
  }
  hand.position.set(-0.42, 0.15, 0.72);
  guitar.add(hand);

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
    update: (time: number, progress = 0.25) => {
      const p = clamp01(progress);
      hourMarkers.forEach((marker, index) => {
        const material = marker.material as any;
        const active = index < Math.round(p * hourMarkers.length);
        material.color.set(active ? "#f1cf83" : "#5e7181");
        material.emissive.set(active ? "#e19b3d" : "#000000");
        material.emissiveIntensity = active ? 0.8 + 0.18 * Math.sin(time * 2.4 + index) : 0;
      });
      hand.position.y = -0.2 + p * 2.2;
      hand.rotation.z = Math.sin(time * 1.3) * 0.045;
      strings.forEach((string, index) => {
        string.rotation.z = Math.sin(time * 8 + index * 0.7) * 0.004;
      });
      frets.forEach((fret, index) => {
        const material = fret.material as any;
        const active = index < Math.round(p * frets.length);
        material.emissive.set(active ? "#b87531" : "#000000");
        material.emissiveIntensity = active ? 0.2 : 0;
      });
      guitar.rotation.y = Math.sin(time * 0.28) * 0.07;
      guitar.rotation.z = Math.sin(time * 0.22) * 0.025;
      camera.position.x = 0.15 + Math.sin(time * 0.12) * 0.3;
      camera.lookAt(0, -0.65, 0);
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

const GEO_TERMS = new Set([
  "airport", "border", "canal", "city", "coast", "country", "harbor",
  "island", "map", "mountain", "ocean", "port", "river", "route",
  "runway", "sea", "shipping", "strait", "terrain", "territory",
]);

export function makeConceptScene(
  width: number,
  height: number,
  sceneData: Record<string, any>,
): ConceptSceneBundle | null {
  const parts = [
    sceneData.title || "",
    sceneData.kicker || "",
    sceneData.semantic_type || "",
    ...(Array.isArray(sceneData.steps) ? sceneData.steps.map((step: any) => step.text || "") : []),
    ...(Array.isArray(sceneData.nodes) ? sceneData.nodes.map((node: any) => node.text || "") : []),
  ];
  const text = parts.join(" ").toLowerCase();
  const tokens = new Set(text.match(/[a-z0-9]+/g) || []);
  const geoCount = Array.from(tokens).filter((token) => GEO_TERMS.has(token)).length;
  if (geoCount >= 2) return null;

  const inactionSignal = tokens.has("inaction") ||\n    (tokens.has("potential") && tokens.has("wasted") && tokens.has("action"));\n  if (inactionSignal && tokens.has("incompetence")) {
    return makePotentialContrast(width, height);
  }
  if (tokens.has("guitar") || tokens.has("ukulele") || tokens.has("banjo") || tokens.has("fretboard")) {
    return makeGuitarPractice(width, height);
  }
  if (["complex", "attainable", "incompetence", "potential", "overwhelm", "overwhelming", "task"].some((token) => tokens.has(token))) {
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
