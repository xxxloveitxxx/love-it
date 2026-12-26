import * as THREE from "three";

export type StickmanSceneBundle = {
  scene: any;
  camera: any;
  update: (time: number, progress?: number, clipTime?: number) => void;
};

type Point = [number, number];
type Pose = {
  x: number; y: number; lean: number; headTilt: number;
  leftElbow: Point; leftHand: Point; rightElbow: Point; rightHand: Point;
  leftKnee: Point; leftFoot: Point; rightKnee: Point; rightFoot: Point;
};

const clamp01 = (value: number) => Math.max(0, Math.min(1, value));
const smooth = (value: number) => {
  const t = clamp01(value);
  return t * t * (3 - 2 * t);
};
const lerp = (a: number, b: number, t: number) => a + (b - a) * t;

const GEO_TERMS = new Set([
  "airport", "border", "canal", "city", "coast", "country", "harbor",
  "island", "map", "mountain", "ocean", "port", "river", "route",
  "runway", "sea", "shipping", "strait", "terrain", "territory",
]);

function point(x: number, y: number): any {
  return new THREE.Vector3(x, y, 0);
}

function makeBone(scene: any, material: any, radius: number) {
  const mesh = new THREE.Mesh(new THREE.CylinderGeometry(1, 1, 1, 9), material);
  mesh.scale.set(radius, 1, radius);
  scene.add(mesh);
  return mesh;
}

function placeBone(mesh: any, from: any, to: any, radius: number) {
  const direction = to.clone().sub(from);
  const length = Math.max(0.001, direction.length());
  mesh.position.copy(from).add(to).multiplyScalar(0.5);
  mesh.quaternion.setFromUnitVectors(new THREE.Vector3(0, 1, 0), direction.normalize());
  mesh.scale.set(radius, length, radius);
}

function makeJoint(scene: any, material: any, radius: number) {
  const mesh = new THREE.Mesh(new THREE.SphereGeometry(radius, 12, 10), material);
  scene.add(mesh);
  return mesh;
}

function moveJoint(mesh: any, p: any) {
  mesh.position.copy(p);
}

function makeRig(scene: any) {
  const boneMaterial = new THREE.MeshStandardMaterial({color: "#ecebe5", roughness: 0.82, metalness: 0.02});
  const jointMaterial = new THREE.MeshStandardMaterial({color: "#f4f1e9", roughness: 0.9});
  const bone = (radius: number) => makeBone(scene, boneMaterial, radius);
  const joint = (radius: number) => makeJoint(scene, jointMaterial, radius);
  return {
    torso: bone(0.075), neck: bone(0.055),
    leftUpperArm: bone(0.052), leftForearm: bone(0.045),
    rightUpperArm: bone(0.052), rightForearm: bone(0.045),
    leftUpperLeg: bone(0.065), leftLowerLeg: bone(0.055),
    rightUpperLeg: bone(0.065), rightLowerLeg: bone(0.055),
    leftFoot: bone(0.055), rightFoot: bone(0.055),
    head: joint(0.245),
    leftShoulder: joint(0.075), rightShoulder: joint(0.075),
    leftElbow: joint(0.065), rightElbow: joint(0.065),
    leftHand: joint(0.065), rightHand: joint(0.065),
    leftHip: joint(0.065), rightHip: joint(0.065),
    leftKnee: joint(0.065), rightKnee: joint(0.065),
    leftAnkle: joint(0.055), rightAnkle: joint(0.055),
  };
}

function applyPose(rig: any, pose: Pose) {
  const root = pose.x;
  const baseY = pose.y;
  const hipCenter = point(root, baseY + 0.98);
  const shoulderCenter = point(root + pose.lean * 0.19, baseY + 2.06);
  const headCenter = point(root + pose.lean * 0.36, baseY + 2.68);
  const leftShoulder = point(shoulderCenter.x - 0.19, shoulderCenter.y);
  const rightShoulder = point(shoulderCenter.x + 0.19, shoulderCenter.y);
  const leftHip = point(root - 0.105, baseY + 0.98);
  const rightHip = point(root + 0.105, baseY + 0.98);
  const leftElbow = point(root + pose.leftElbow[0], baseY + pose.leftElbow[1]);
  const leftHand = point(root + pose.leftHand[0], baseY + pose.leftHand[1]);
  const rightElbow = point(root + pose.rightElbow[0], baseY + pose.rightElbow[1]);
  const rightHand = point(root + pose.rightHand[0], baseY + pose.rightHand[1]);
  const leftKnee = point(root + pose.leftKnee[0], baseY + pose.leftKnee[1]);
  const leftFoot = point(root + pose.leftFoot[0], baseY + pose.leftFoot[1]);
  const rightKnee = point(root + pose.rightKnee[0], baseY + pose.rightKnee[1]);
  const rightFoot = point(root + pose.rightFoot[0], baseY + pose.rightFoot[1]);
  const headBase = point(headCenter.x, headCenter.y - 0.245);

  placeBone(rig.torso, hipCenter, shoulderCenter, 0.075);
  placeBone(rig.neck, shoulderCenter, headBase, 0.055);
  placeBone(rig.leftUpperArm, leftShoulder, leftElbow, 0.052);
  placeBone(rig.leftForearm, leftElbow, leftHand, 0.045);
  placeBone(rig.rightUpperArm, rightShoulder, rightElbow, 0.052);
  placeBone(rig.rightForearm, rightElbow, rightHand, 0.045);
  placeBone(rig.leftUpperLeg, leftHip, leftKnee, 0.065);
  placeBone(rig.leftLowerLeg, leftKnee, leftFoot, 0.055);
  placeBone(rig.rightUpperLeg, rightHip, rightKnee, 0.065);
  placeBone(rig.rightLowerLeg, rightKnee, rightFoot, 0.055);
  placeBone(rig.leftFoot, leftFoot, point(leftFoot.x + 0.22, leftFoot.y - 0.025), 0.055);
  placeBone(rig.rightFoot, rightFoot, point(rightFoot.x + 0.22, rightFoot.y - 0.025), 0.055);

  moveJoint(rig.head, headCenter);
  rig.head.rotation.z = pose.headTilt;
  moveJoint(rig.leftShoulder, leftShoulder);
  moveJoint(rig.rightShoulder, rightShoulder);
  moveJoint(rig.leftElbow, leftElbow);
  moveJoint(rig.rightElbow, rightElbow);
  moveJoint(rig.leftHand, leftHand);
  moveJoint(rig.rightHand, rightHand);
  moveJoint(rig.leftHip, leftHip);
  moveJoint(rig.rightHip, rightHip);
  moveJoint(rig.leftKnee, leftKnee);
  moveJoint(rig.rightKnee, rightKnee);
  moveJoint(rig.leftAnkle, leftFoot);
  moveJoint(rig.rightAnkle, rightFoot);
}

function standingPose(x: number, time = 0): Pose {
  const sway = Math.sin(time * 1.7) * 0.035;
  return {
    x, y: 0, lean: sway, headTilt: -sway * 0.45,
    leftElbow: [-0.30, 1.62], leftHand: [-0.29, 1.23],
    rightElbow: [0.30, 1.62], rightHand: [0.29, 1.23],
    leftKnee: [-0.23, 0.54], leftFoot: [-0.27, 0.12],
    rightKnee: [0.23, 0.54], rightFoot: [0.27, 0.12],
  };
}

function walkingPose(x: number, time: number, baseY = 0): Pose {
  const phase = time * 7.1;
  const stride = Math.sin(phase);
  const leftLift = Math.max(0, Math.cos(phase)) * 0.28;
  const rightLift = Math.max(0, -Math.cos(phase)) * 0.28;
  const leftFootX = -0.04 + stride * 0.36;
  const rightFootX = 0.04 - stride * 0.36;
  return {
    x, y: baseY, lean: 0.12, headTilt: -0.035,
    leftElbow: [-0.28 - stride * 0.13, 1.66],
    leftHand: [-0.36 - stride * 0.22, 1.28],
    rightElbow: [0.28 + stride * 0.13, 1.66],
    rightHand: [0.36 + stride * 0.22, 1.28],
    leftKnee: [leftFootX * 0.55 - 0.08, 0.58 + leftLift * 0.4],
    leftFoot: [leftFootX, 0.12 + leftLift],
    rightKnee: [rightFootX * 0.55 + 0.08, 0.58 + rightLift * 0.4],
    rightFoot: [rightFootX, 0.12 + rightLift],
  };
}

function mixPose(a: Pose, b: Pose, amount: number): Pose {
  const t = smooth(amount);
  return {
    x: lerp(a.x, b.x, t), y: lerp(a.y, b.y, t),
    lean: lerp(a.lean, b.lean, t), headTilt: lerp(a.headTilt, b.headTilt, t),
    leftElbow: [lerp(a.leftElbow[0], b.leftElbow[0], t), lerp(a.leftElbow[1], b.leftElbow[1], t)],
    leftHand: [lerp(a.leftHand[0], b.leftHand[0], t), lerp(a.leftHand[1], b.leftHand[1], t)],
    rightElbow: [lerp(a.rightElbow[0], b.rightElbow[0], t), lerp(a.rightElbow[1], b.rightElbow[1], t)],
    rightHand: [lerp(a.rightHand[0], b.rightHand[0], t), lerp(a.rightHand[1], b.rightHand[1], t)],
    leftKnee: [lerp(a.leftKnee[0], b.leftKnee[0], t), lerp(a.leftKnee[1], b.leftKnee[1], t)],
    leftFoot: [lerp(a.leftFoot[0], b.leftFoot[0], t), lerp(a.leftFoot[1], b.leftFoot[1], t)],
    rightKnee: [lerp(a.rightKnee[0], b.rightKnee[0], t), lerp(a.rightKnee[1], b.rightKnee[1], t)],
    rightFoot: [lerp(a.rightFoot[0], b.rightFoot[0], t), lerp(a.rightFoot[1], b.rightFoot[1], t)],
  };
}

function makeCube(scene: any, size: number, x: number, y: number, color = "#8794a0") {
  const mesh = new THREE.Mesh(
    new THREE.BoxGeometry(size, size, size),
    new THREE.MeshStandardMaterial({color, roughness: 0.86, metalness: 0.02}),
  );
  mesh.position.set(x, y, -0.12);
  scene.add(mesh);
  return mesh;
}

function makeBaseScene(width: number, height: number) {
  const scene = new THREE.Scene();
  scene.background = new THREE.Color("#111820");
  scene.add(new THREE.HemisphereLight("#e4e8eb", "#222a31", 1.8));
  const key = new THREE.DirectionalLight("#ffffff", 1.7);
  key.position.set(-4, 8, 8);
  scene.add(key);
  const floor = new THREE.Mesh(
    new THREE.BoxGeometry(18, 0.07, 0.45),
    new THREE.MeshStandardMaterial({color: "#202a32", roughness: 0.95}),
  );
  floor.position.set(0, -0.045, -0.25);
  scene.add(floor);
  const viewHeight = 8.1;
  const viewWidth = viewHeight * width / Math.max(1, height);
  const camera = new THREE.OrthographicCamera(
    -viewWidth / 2, viewWidth / 2, viewHeight / 2, -viewHeight / 2, 0.1, 50,
  );
  camera.position.set(0, 2.45, 14);
  camera.lookAt(0, 2.45, 0);
  return {scene, camera};
}

function makePracticeScene(width: number, height: number, duration: number): StickmanSceneBundle {
  const {scene, camera} = makeBaseScene(width, height);
  const rig = makeRig(scene);
  const platform = new THREE.Mesh(
    new THREE.BoxGeometry(1.1, 0.22, 0.6),
    new THREE.MeshStandardMaterial({color: "#6e7c87", roughness: 0.9}),
  );
  platform.position.set(0.72, 0.1, -0.18);
  scene.add(platform);
  const placed = [0, 1, 2].map((i) => makeCube(scene, 0.36, 0.72, 0.42 + i * 0.36, "#88959e"));
  const carried = makeCube(scene, 0.34, -0.1, 0.34, "#c3bda9");

  return {
    scene, camera,
    update: (time: number) => {
      const cycleFloat = clamp01(time / Math.max(1, duration)) * 3;
      const completed = Math.min(placed.length, Math.floor(cycleFloat));
      const phase = cycleFloat - Math.floor(cycleFloat);
      placed.forEach((block, index) => { block.visible = index < completed; });
      const lift = smooth((phase - 0.18) / 0.54);
      const returnReach = smooth((phase - 0.78) / 0.18);
      const blockX = lerp(-0.12, 0.66, lift);
      const stackY = 0.39 + completed * 0.36;
      const blockY = lerp(0.34, Math.min(1.55, stackY), lift) + Math.sin(lift * Math.PI) * 0.24;
      carried.position.set(blockX, blockY, 0.12);
      const pose = standingPose(-0.82, time);
      pose.lean = 0.12 + (1 - returnReach) * 0.08;
      pose.headTilt = -0.10;
      pose.rightHand = [blockX + 0.82, blockY + 0.02];
      pose.rightElbow = [blockX + 0.46, blockY + 0.42];
      pose.leftHand = [-0.36, 1.30];
      pose.leftElbow = [-0.30, 1.66];
      if (phase < 0.18) {
        pose.rightHand = [0.58, 0.72];
        pose.rightElbow = [0.28, 1.18];
        pose.lean = 0.23;
      }
      applyPose(rig, pose);
    },
  };
}

function makeDelayScene(width: number, height: number, duration: number): StickmanSceneBundle {
  const {scene, camera} = makeBaseScene(width, height);
  const rig = makeRig(scene);
  const target = makeCube(scene, 0.72, 1.05, 0.36, "#9a9b91");
  const targetPlatform = new THREE.Mesh(
    new THREE.BoxGeometry(0.95, 0.18, 0.5),
    new THREE.MeshStandardMaterial({color: "#64717a", roughness: 0.92}),
  );
  targetPlatform.position.set(1.05, 0.09, -0.22);
  scene.add(targetPlatform);
  return {
    scene, camera,
    update: (time: number) => {
      const progress = clamp01(time / Math.max(1, duration));
      const wait = smooth(progress / 0.62);
      const start = standingPose(-0.95, time);
      const slumped: Pose = {
        ...start, y: -0.02, lean: 0.32, headTilt: 0.38,
        leftElbow: [-0.36, 1.30], leftHand: [-0.23, 1.02],
        rightElbow: [0.34, 1.28], rightHand: [0.22, 1.00],
        leftKnee: [-0.42, 0.48], leftFoot: [-0.62, 0.12],
        rightKnee: [0.36, 0.46], rightFoot: [0.55, 0.12],
      };
      const stand = standingPose(-0.95, time);
      const moving = walkingPose(lerp(-0.95, 0.48, smooth((progress - 0.63) / 0.37)),
        time, smooth((progress - 0.63) / 0.37) * 0.12);
      const pose = progress < 0.63
        ? mixPose(slumped, stand, wait)
        : mixPose(stand, moving, smooth((progress - 0.63) / 0.37));
      const reach = smooth((progress - 0.78) / 0.2);
      pose.rightHand = [lerp(0.35, 1.0, reach), lerp(1.28, 0.72, reach)];
      pose.rightElbow = [lerp(0.28, 0.68, reach), lerp(1.62, 1.12, reach)];
      target.position.set(1.05, 0.36 + 0.24 * reach, 0.12);
      applyPose(rig, pose);
    },
  };
}

function makeGuitarScene(width: number, height: number, duration: number): StickmanSceneBundle {
  const {scene, camera} = makeBaseScene(width, height);
  const rig = makeRig(scene);
  const guitar = new THREE.Group();
  guitar.position.set(-0.55, 1.38, -0.24);
  const wood = new THREE.MeshStandardMaterial({color: "#9b6848", roughness: 0.82});
  const body = new THREE.Mesh(new THREE.SphereGeometry(0.55, 20, 16), wood);
  body.scale.set(0.66, 0.94, 0.22);
  guitar.add(body);
  const waist = new THREE.Mesh(new THREE.SphereGeometry(0.38, 18, 14), wood);
  waist.scale.set(0.78, 0.76, 0.2);
  waist.position.y = 0.28;
  guitar.add(waist);
  const neck = new THREE.Mesh(
    new THREE.BoxGeometry(0.16, 1.52, 0.13),
    new THREE.MeshStandardMaterial({color: "#5b493d", roughness: 0.72}),
  );
  neck.position.set(0.26, 0.73, 0.02);
  neck.rotation.z = -0.36;
  guitar.add(neck);
  const soundHole = new THREE.Mesh(
    new THREE.CircleGeometry(0.14, 20),
    new THREE.MeshBasicMaterial({color: "#172027"}),
  );
  soundHole.position.set(0, 0.02, 0.13);
  guitar.add(soundHole);
  for (let i = 0; i < 4; i += 1) {
    const fret = new THREE.Mesh(
      new THREE.BoxGeometry(0.17, 0.025, 0.018),
      new THREE.MeshBasicMaterial({color: "#d5d3c9"}),
    );
    fret.position.set(0.26 + i * 0.034, 0.25 + i * 0.21, 0.105);
    fret.rotation.z = -0.36;
    guitar.add(fret);
  }
  scene.add(guitar);
  return {
    scene, camera,
    update: (time: number) => {
      const progress = clamp01(time / Math.max(1, duration));
      const strum = Math.sin(time * 9.2);
      const pose = standingPose(-0.98, time);
      pose.lean = 0.045 + Math.sin(time * 2.1) * 0.035;
      pose.headTilt = 0.10;
      pose.leftElbow = [0.26, 1.94];
      pose.leftHand = [0.70 + progress * 0.08, 2.12 + progress * 0.16];
      pose.rightElbow = [0.36, 1.70];
      pose.rightHand = [0.39, 1.34 + strum * 0.15];
      pose.leftKnee = [-0.20, 0.54 + Math.max(0, Math.sin(time * 4)) * 0.05];
      pose.rightKnee = [0.22, 0.54 + Math.max(0, Math.cos(time * 4)) * 0.05];
      applyPose(rig, pose);
      guitar.rotation.z = Math.sin(time * 1.7) * 0.025;
    },
  };
}

function makeComplexityScene(width: number, height: number, duration: number): StickmanSceneBundle {
  const {scene, camera} = makeBaseScene(width, height);
  const rig = makeRig(scene);
  const size = 0.62;
  // Four pieces begin as one compact obstacle, then become separate climbable steps.
  const start = [[-0.28, 0.31], [0.34, 0.31], [-0.28, 0.93], [0.34, 0.93]];
  const end = [[-0.45, 0.31], [0.25, 0.76], [0.95, 1.21], [1.65, 1.66]];
  const blocks = start.map((p, i) => makeCube(scene, size, p[0], p[1], i % 2 ? "#9aa5ad" : "#7f8e99"));
  return {
    scene, camera,
    update: (time: number) => {
      const progress = clamp01(time / Math.max(1, duration));
      const breakApart = smooth((progress - 0.28) / 0.36);
      blocks.forEach((block, index) => {
        const from = new THREE.Vector3(start[index][0], start[index][1], -0.12);
        const to = new THREE.Vector3(end[index][0], end[index][1], -0.12);
        block.position.lerpVectors(from, to, breakApart);
        block.rotation.z = Math.sin(time * 2.2 + index) * 0.025 * breakApart;
        const push = (1 - breakApart) * smooth(progress / 0.27);
        if (push > 0) block.position.x += push * 0.1;
      });
      if (progress < 0.38) {
        const pose: Pose = {
          ...standingPose(-1.34, time), lean: 0.34, headTilt: -0.05,
          leftElbow: [0.14, 1.83], leftHand: [0.72, 1.82],
          rightElbow: [0.30, 1.78], rightHand: [0.76, 1.78],
          leftKnee: [-0.37, 0.56], leftFoot: [-0.48, 0.12],
          rightKnee: [0.20, 0.62], rightFoot: [0.13, 0.12],
        };
        applyPose(rig, pose);
      } else {
        const climb = smooth((progress - 0.42) / 0.58);
        const x = lerp(-1.22, 1.18, climb);
        const baseY = climb * 1.85;
        const pose = walkingPose(x, time, baseY);
        pose.lean = 0.10;
        pose.leftHand = [-0.30, 2.0 + Math.sin(time * 4.8) * 0.12];
        pose.rightHand = [0.35, 2.12 + Math.cos(time * 4.8) * 0.12];
        pose.leftElbow = [-0.17, 1.86];
        pose.rightElbow = [0.20, 1.88];
        if (progress > 0.88) {
          const reach = smooth((progress - 0.88) / 0.12);
          pose.rightHand = [lerp(0.35, 0.76, reach), lerp(2.12, 2.56, reach)];
          pose.rightElbow = [0.34, 2.02];
        }
        applyPose(rig, pose);
      }
    },
  };
}

function makeLiftScene(width: number, height: number, duration: number): StickmanSceneBundle {
  const {scene, camera} = makeBaseScene(width, height);
  const rig = makeRig(scene);
  const block = makeCube(scene, 0.72, 0.2, 0.36, "#a4a49a");
  return {
    scene, camera,
    update: (time: number) => {
      const progress = clamp01(time / Math.max(1, duration));
      const lift = smooth((progress - 0.18) / 0.64);
      const y = lerp(0.38, 2.25, lift);
      block.position.set(-0.1, y, 0.12);
      const pose = standingPose(-0.82, time);
      pose.lean = progress < 0.18 ? 0.30 : lerp(0.30, -0.08, lift);
      pose.leftElbow = [-0.12, lerp(1.36, 2.16, lift)];
      pose.leftHand = [0.20, y + 0.12];
      pose.rightElbow = [0.28, lerp(1.34, 2.18, lift)];
      pose.rightHand = [0.68, y + 0.12];
      pose.leftKnee = [-0.36, lerp(0.45, 0.58, lift)];
      pose.leftFoot = [-0.40, 0.12];
      pose.rightKnee = [0.30, lerp(0.45, 0.58, lift)];
      pose.rightFoot = [0.32, 0.12];
      applyPose(rig, pose);
    },
  };
}

export function makeStickmanScene(
  width: number, height: number, sceneData: Record<string, any>, sceneDuration = 5,
): StickmanSceneBundle | null {
  const visual = sceneData.visual_scene || {};
  const objects = Array.isArray(visual.objects) ? visual.objects : [];
  const actions = Array.isArray(visual.actions) ? visual.actions : [];
  const evidence = [
    ...actions.map((item: any) => item.evidence || ""),
    ...(Array.isArray(visual.connections) ? visual.connections.map((item: any) => item.evidence || "") : []),
  ];
  const text = [
    sceneData.title || "", sceneData.kicker || "", sceneData.semantic_type || "",
    ...objects.map((item: any) => String(item.kind || "") + " " + String(item.label || "")),
    ...(Array.isArray(sceneData.steps) ? sceneData.steps.map((item: any) => item.text || "") : []),
    ...(Array.isArray(sceneData.nodes) ? sceneData.nodes.map((item: any) => item.text || "") : []),
    ...(Array.isArray(sceneData.items) ? sceneData.items.map((item: any) => item.text || "") : []),
    ...evidence,
  ].join(" ").toLowerCase();
  const tokens = new Set(text.match(/[a-z0-9]+/g) || []);
  const geoCount = Array.from(tokens).filter((token) => GEO_TERMS.has(token)).length;
  if (geoCount >= 2) return null;

  const actionNames = actions.map((item: any) => String(item.action || "").toLowerCase());
  const hasComplexity = tokens.has("complex") || tokens.has("attainable") ||
    actionNames.some((name: string) => ["shrink", "split", "break", "transform", "simplify"].includes(name));
  const hasGuitar = ["guitar", "ukulele", "banjo", "fretboard"].some((token) => tokens.has(token));
  const hasDelay = ["decade", "delay", "delaying", "procrastinate", "procrastination", "inaction", "waiting"].some((token) => tokens.has(token));
  const hasLearning = ["competent", "competence", "learn", "learning", "practice", "skill", "hours", "mastery"].some((token) => tokens.has(token));
  const isLift = actionNames.some((name: string) => ["lift", "carry", "pick", "raise"].includes(name));
  const isWalk = actionNames.some((name: string) => ["walk", "move", "travel", "climb"].includes(name));

  // The stickman is the explanatory subject. Contextual objects cannot override
  // the scene's action or relationship when selecting its animation.
  if (hasComplexity) return makeComplexityScene(width, height, sceneDuration);
  if (hasDelay) return makeDelayScene(width, height, sceneDuration);
  if (hasGuitar) return makeGuitarScene(width, height, sceneDuration);
  if (isLift) return makeLiftScene(width, height, sceneDuration);
  if (isWalk) return makeDelayScene(width, height, sceneDuration);
  if (hasLearning) return makePracticeScene(width, height, sceneDuration);
  return makePracticeScene(width, height, sceneDuration);
}
