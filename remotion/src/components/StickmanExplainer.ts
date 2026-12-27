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

type MotionFamily = "locomotion" | "force" | "rhythmic" | "manipulation" | "recovery";
type MotionBeat = {
  family: MotionFamily;
  start: number;
  duration: number;
  weight: number;
  side: number;
};
type MotionPlan = {beats: MotionBeat[]; seed: number};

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

function makeRig(scene: any): any {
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

function solveTwoBone(
  start: any, requestedEnd: any, upperLength: number, lowerLength: number, preferredJoint: any,
): {joint: any; end: any} {
  const delta = requestedEnd.clone().sub(start);
  let distance = Math.max(0.0001, Math.hypot(delta.x, delta.y));
  const minReach = Math.abs(upperLength - lowerLength) + 0.001;
  const maxReach = upperLength + lowerLength - 0.004;
  const clampedDistance = Math.max(minReach, Math.min(maxReach, distance));
  const direction = delta.multiplyScalar(1 / distance);
  const end = start.clone().add(direction.clone().multiplyScalar(clampedDistance));
  distance = clampedDistance;

  const along = (
    upperLength * upperLength - lowerLength * lowerLength + distance * distance
  ) / (2 * distance);
  const height = Math.sqrt(Math.max(0, upperLength * upperLength - along * along));
  const perpendicular = new THREE.Vector3(-direction.y, direction.x, 0);
  const center = start.clone().add(direction.multiplyScalar(along));
  const first = center.clone().add(perpendicular.clone().multiplyScalar(height));
  const second = center.clone().sub(perpendicular.clone().multiplyScalar(height));

  // Keep the authored bend direction while enforcing constant bone lengths.
  const firstError = first.distanceToSquared(preferredJoint);
  const secondError = second.distanceToSquared(preferredJoint);
  return {joint: firstError <= secondError ? first : second, end};
}

function applyPose(rig: any, pose: Pose, time = 0) {
  pose = applyMotionLayer(pose, rig.motion, time);
  const root = pose.x;
  const baseY = pose.y;
  const hipCenter = point(root, baseY + 0.98);
  const shoulderCenter = point(root + pose.lean * 0.34, baseY + 2.06);
  const headCenter = point(root + pose.lean * 0.52, baseY + 2.68);
  const leftShoulder = point(shoulderCenter.x - 0.19, shoulderCenter.y);
  const rightShoulder = point(shoulderCenter.x + 0.19, shoulderCenter.y);
  const leftHip = point(root - 0.105, baseY + 0.98);
  const rightHip = point(root + 0.105, baseY + 0.98);
  const preferredLeftElbow = point(root + pose.leftElbow[0], baseY + pose.leftElbow[1]);
  const preferredRightElbow = point(root + pose.rightElbow[0], baseY + pose.rightElbow[1]);
  const preferredLeftKnee = point(root + pose.leftKnee[0], baseY + pose.leftKnee[1]);
  const preferredRightKnee = point(root + pose.rightKnee[0], baseY + pose.rightKnee[1]);

  // All limb segments use fixed lengths. The authored end-effector targets
  // remain the intent, while the elbow/knee is solved to avoid stretch or lockout.
  const leftArm = solveTwoBone(
    leftShoulder,
    point(root + pose.leftHand[0], baseY + pose.leftHand[1]),
    0.52, 0.47, preferredLeftElbow,
  );
  const rightArm = solveTwoBone(
    rightShoulder,
    point(root + pose.rightHand[0], baseY + pose.rightHand[1]),
    0.52, 0.47, preferredRightElbow,
  );
  const leftLeg = solveTwoBone(
    leftHip,
    point(root + pose.leftFoot[0], baseY + pose.leftFoot[1]),
    0.49, 0.45, preferredLeftKnee,
  );
  const rightLeg = solveTwoBone(
    rightHip,
    point(root + pose.rightFoot[0], baseY + pose.rightFoot[1]),
    0.49, 0.45, preferredRightKnee,
  );

  placeBone(rig.torso, hipCenter, shoulderCenter, 0.075);
  const headBase = point(headCenter.x, headCenter.y - 0.245);
  placeBone(rig.neck, shoulderCenter, headBase, 0.055);
  placeBone(rig.leftUpperArm, leftShoulder, leftArm.joint, 0.052);
  placeBone(rig.leftForearm, leftArm.joint, leftArm.end, 0.045);
  placeBone(rig.rightUpperArm, rightShoulder, rightArm.joint, 0.052);
  placeBone(rig.rightForearm, rightArm.joint, rightArm.end, 0.045);
  placeBone(rig.leftUpperLeg, leftHip, leftLeg.joint, 0.065);
  placeBone(rig.leftLowerLeg, leftLeg.joint, leftLeg.end, 0.055);
  placeBone(rig.rightUpperLeg, rightHip, rightLeg.joint, 0.065);
  placeBone(rig.rightLowerLeg, rightLeg.joint, rightLeg.end, 0.055);
  placeBone(rig.leftFoot, leftLeg.end, point(leftLeg.end.x + 0.22, leftLeg.end.y - 0.025), 0.055);
  placeBone(rig.rightFoot, rightLeg.end, point(rightLeg.end.x + 0.22, rightLeg.end.y - 0.025), 0.055);

  moveJoint(rig.head, headCenter);
  rig.head.rotation.z = pose.headTilt;
  moveJoint(rig.leftShoulder, leftShoulder);
  moveJoint(rig.rightShoulder, rightShoulder);
  moveJoint(rig.leftElbow, leftArm.joint);
  moveJoint(rig.rightElbow, rightArm.joint);
  moveJoint(rig.leftHand, leftArm.end);
  moveJoint(rig.rightHand, rightArm.end);
  moveJoint(rig.leftHip, leftHip);
  moveJoint(rig.rightHip, rightHip);
  moveJoint(rig.leftKnee, leftLeg.joint);
  moveJoint(rig.rightKnee, rightLeg.joint);
  moveJoint(rig.leftAnkle, leftLeg.end);
  moveJoint(rig.rightAnkle, rightLeg.end);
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


function motionFamily(action: string): MotionFamily {
  const name = String(action || "").toLowerCase().replace(/[^a-z_]/g, "");
  if (/(fall|collapse|recover|stand_up)/.test(name)) return "recovery";
  if (/(walk|run|move|travel|climb|step|approach|retreat)/.test(name)) return "locomotion";
  if (/(push|pull|lift|carry|pick|raise|drag|hold|support)/.test(name)) return "force";
  if (/(play|strum|practice|dance|perform|sing)/.test(name)) return "rhythmic";
  return "manipulation";
}

/**
 * Converts the planner's timed action events into a reusable body-motion score.
 * The score is independent of the prop/scene layout; every scene uses the same
 * full-body balance, stance, gait and secondary-motion solver.
 */
function makeMotionPlan(sceneData: Record<string, any>, duration: number, sceneStart: number): MotionPlan {
  const safeDuration = Math.max(0.5, Number.isFinite(duration) ? duration : 5);
  const visual = sceneData.visual_scene || {};
  const objects = Array.isArray(visual.objects) ? visual.objects : [];
  const actions = Array.isArray(visual.actions) ? visual.actions : [];
  const beats: MotionBeat[] = [];

  for (const item of actions) {
    const action = String(item?.action || "").trim();
    if (!action) continue;
    const at = Number(item.at);
    const localAt = Number.isFinite(at) ? at - sceneStart : 0;
    const start = Math.max(0, Math.min(safeDuration * 0.82, localAt - 0.32));
    const available = Math.max(0.45, safeDuration - start);
    const target = objects.find((object: any) => String(object.id || "") === String(item.target || ""));
    const side = target?.side === "left" ? -1 : target?.side === "right" ? 1 : 0;
    beats.push({
      family: motionFamily(action),
      start,
      duration: Math.min(3.6, available),
      weight: Math.max(0.55, Math.min(1.15, Number(item.intensity) || 0.92)),
      side,
    });
  }

  // Some conservative planner-generated teaching beats do not yet carry a
  // model action. Give those beats a general physical activity profile rather
  // than leaving the character as a static prop. This only chooses a movement
  // family; it does not prescribe a scene-specific pose.
  if (beats.length === 0) {
    const context = [
      sceneData.title || "", sceneData.kicker || "", sceneData.semantic_type || "",
      ...((Array.isArray(sceneData.steps) ? sceneData.steps : []).map((step: any) => step.text || "")),
    ].join(" ").toLowerCase();
    let family: MotionFamily = "manipulation";
    if (/(guitar|instrument|strum|music|play)/.test(context)) family = "rhythmic";
    else if (/(walk|travel|delay|decade|procrast|inaction|retreat)/.test(context)) family = "locomotion";
    else if (/(push|lift|carry|climb|complex|attainable|obstacle)/.test(context)) family = "force";
    beats.push({
      family,
      start: 0.08,
      duration: Math.max(0.45, safeDuration * 0.86),
      weight: 0.76,
      side: 0,
    });
  }

  beats.sort((a, b) => a.start - b.start);
  return {beats, seed: (String(sceneData.title || "").length % 7) * 0.31};
}

/**
 * Full-body procedural follow-through applied to every authored pose:
 * planted-foot compensation, alternating gait, load/squat/release, rhythmic
 * weight shifts, and head/torso counter-motion. The authored hand contacts
 * remain the targets, while legs and core react to the action taking place.
 */
function applyMotionLayer(pose: Pose, plan: MotionPlan | undefined, time: number): Pose {
  const out: Pose = {
    ...pose,
    leftElbow: [...pose.leftElbow] as Point,
    leftHand: [...pose.leftHand] as Point,
    rightElbow: [...pose.rightElbow] as Point,
    rightHand: [...pose.rightHand] as Point,
    leftKnee: [...pose.leftKnee] as Point,
    leftFoot: [...pose.leftFoot] as Point,
    rightKnee: [...pose.rightKnee] as Point,
    rightFoot: [...pose.rightFoot] as Point,
  };
  const seed = plan?.seed || 0;
  // Breathing and small balance corrections persist between deliberate actions.
  out.y += Math.sin(time * 2.05 + seed) * 0.009;
  out.headTilt += Math.sin(time * 1.35 + seed * 0.7) * 0.012;

  for (const beat of plan?.beats || []) {
    const elapsed = time - beat.start;
    if (elapsed < 0 || elapsed > beat.duration) continue;
    const phase = clamp01(elapsed / Math.max(0.45, beat.duration));
    const enter = smooth(phase / 0.16);
    const leave = 1 - smooth((phase - 0.82) / 0.18);
    const active = enter * leave * beat.weight;
    if (active <= 0.001) continue;
    const side = beat.side || 1;

    if (beat.family === "locomotion") {
      const gait = elapsed * 7.1 + seed;
      const stride = Math.sin(gait);
      const leftLift = Math.max(0, Math.cos(gait));
      const rightLift = Math.max(0, -Math.cos(gait));
      out.leftFoot[0] += stride * 0.085 * active;
      out.rightFoot[0] -= stride * 0.085 * active;
      out.leftFoot[1] += leftLift * 0.12 * active;
      out.rightFoot[1] += rightLift * 0.12 * active;
      out.leftKnee[0] += stride * 0.045 * active;
      out.rightKnee[0] -= stride * 0.045 * active;
      out.leftKnee[1] += leftLift * 0.075 * active;
      out.rightKnee[1] += rightLift * 0.075 * active;
      out.y += Math.abs(stride) * 0.022 * active;
      out.lean += 0.045 * active + Math.max(0, stride) * 0.018 * active;
      out.headTilt -= 0.018 * active;
    } else if (beat.family === "force") {
      // Load the stance before effort, then extend through the hips and knees.
      const load = Math.sin(Math.PI * phase);
      const drive = smooth(phase / 0.23) * (1 - smooth((phase - 0.76) / 0.24));
      const release = smooth((phase - 0.58) / 0.38);
      const squat = 0.052 * load * active;
      out.y += -squat + 0.035 * release * active;
      // Keep feet planted in world space while the pelvis drops; hands counter
      // the pelvis offset so a push/lift maintains contact with its prop.
      out.leftFoot[1] += squat;
      out.rightFoot[1] += squat;
      out.leftHand[1] += squat * 0.76;
      out.rightHand[1] += squat * 0.76;
      out.leftKnee[1] -= 0.075 * load * active;
      out.rightKnee[1] -= 0.075 * load * active;
      out.leftFoot[0] -= 0.025 * side * drive * active;
      out.rightFoot[0] -= 0.025 * side * drive * active;
      out.x += side * 0.025 * drive * active;
      out.lean += side * 0.075 * drive * active;
      out.headTilt -= side * 0.025 * drive * active;
    } else if (beat.family === "rhythmic") {
      const pulse = Math.sin(elapsed * 6.2 + seed);
      const counterPulse = Math.sin(elapsed * 6.2 + seed + Math.PI);
      out.x += pulse * 0.032 * active;
      out.y += Math.max(0, pulse) * 0.026 * active;
      out.lean += 0.025 * active + Math.abs(pulse) * 0.025 * active;
      out.leftFoot[1] += Math.max(0, pulse) * 0.045 * active;
      out.rightFoot[1] += Math.max(0, counterPulse) * 0.045 * active;
      out.leftKnee[1] += Math.max(0, pulse) * 0.025 * active;
      out.rightKnee[1] += Math.max(0, counterPulse) * 0.025 * active;
      out.headTilt += pulse * 0.018 * active;
    } else if (beat.family === "recovery") {
      const collapse = Math.sin(Math.PI * phase);
      const regain = smooth((phase - 0.55) / 0.4);
      out.y -= 0.065 * collapse * active;
      out.lean += 0.09 * (1 - regain) * active - 0.035 * regain * active;
      out.leftKnee[1] -= 0.06 * collapse * active;
      out.rightKnee[1] -= 0.06 * collapse * active;
      out.headTilt += 0.035 * (1 - regain) * active;
    } else {
      // Generic hand-work actions: the torso counterbalances the reaching side
      // and the supporting leg absorbs the small shifts instead of freezing.
      const reach = Math.sin(phase * Math.PI * 2.2 + seed);
      out.x -= reach * 0.035 * active;
      out.lean += 0.045 * active + Math.abs(reach) * 0.018 * active;
      out.leftKnee[0] -= reach * 0.025 * active;
      out.rightKnee[0] -= reach * 0.025 * active;
      out.leftFoot[0] -= reach * 0.018 * active;
      out.rightFoot[0] -= reach * 0.018 * active;
      out.headTilt -= 0.028 * active;
    }
  }

  // Feet must not sink through the floor when the procedural layer crouches.
  out.leftFoot[1] = Math.max(0.075, out.leftFoot[1]);
  out.rightFoot[1] = Math.max(0.075, out.rightFoot[1]);
  return out;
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
  // Keep the character and contact point above the caption-safe lower band.
  camera.position.set(0, 1.95, 14);
  camera.lookAt(0, 1.95, 0);
  return {scene, camera};
}

function makePracticeScene(width: number, height: number, duration: number, motion: MotionPlan): StickmanSceneBundle {
  const {scene, camera} = makeBaseScene(width, height);
  const rig = makeRig(scene);
  rig.motion = motion;
  const rootX = -0.98;
  const pickupX = -0.48;
  const stackX = 0.56;
  const platform = new THREE.Mesh(
    new THREE.BoxGeometry(0.92, 0.16, 0.62),
    new THREE.MeshStandardMaterial({color: "#46535c", roughness: 0.92}),
  );
  platform.position.set(stackX, 0.08, -0.22);
  scene.add(platform);

  const placed = [0, 1, 2].map((index) => {
    const block = makeCube(scene, 0.31, stackX, 0.36 + index * 0.31, "#9ba6ad");
    block.visible = false;
    return block;
  });
  const carried = makeCube(scene, 0.29, pickupX, 0.34, "#d0c6ad");

  return {
    scene, camera,
    update: (time: number) => {
      const cycle = clamp01(time / Math.max(1, duration)) * 3;
      const completed = Math.min(3, Math.floor(cycle));
      const phase = cycle >= 3 ? 1 : cycle - Math.floor(cycle);
      const travel = smooth((phase - 0.12) / 0.62);
      const liftArc = Math.sin(travel * Math.PI);
      const blockX = lerp(pickupX, stackX, travel);
      const targetY = 0.35 + completed * 0.31;
      const blockY = lerp(0.34, targetY, travel) + liftArc * 0.18;

      placed.forEach((block, index) => {
        block.visible = index < completed;
        block.position.set(stackX, 0.36 + index * 0.31, 0.10);
      });
      carried.visible = completed < 3;
      carried.position.set(blockX, blockY, 0.16);
      if (completed < 3 && phase > 0.88) {
        placed[completed].visible = true;
        placed[completed].position.set(stackX, targetY, 0.10);
        carried.visible = false;
      }

      const pose = standingPose(rootX, time);
      const crouch = 1 - smooth((phase - 0.04) / 0.34);
      pose.lean = 0.18 + crouch * 0.20 + travel * 0.04;
      pose.headTilt = -0.08 - crouch * 0.10;
      pose.leftKnee = [-0.28, 0.53 - crouch * 0.13];
      pose.rightKnee = [0.24, 0.53 - crouch * 0.13];
      pose.leftFoot = [-0.36, 0.12];
      pose.rightFoot = [0.34, 0.12];

      // Both hands stay on the object throughout the lift-and-place movement.
      const leftHandX = blockX - 0.16;
      const rightHandX = blockX + 0.16;
      const handY = blockY + 0.08;
      pose.leftHand = [leftHandX - rootX, handY];
      pose.rightHand = [rightHandX - rootX, handY];
      pose.leftElbow = [lerp(-0.88, leftHandX - 0.28, travel) - rootX,
        lerp(1.10, handY + 0.42, travel)];
      pose.rightElbow = [lerp(-0.62, rightHandX + 0.25, travel) - rootX,
        lerp(1.08, handY + 0.42, travel)];
      applyPose(rig, pose, time);
    },
  };
}

function makeDelayScene(width: number, height: number, duration: number, motion: MotionPlan): StickmanSceneBundle {
  const {scene, camera} = makeBaseScene(width, height);
  const rig = makeRig(scene);
  rig.motion = motion;
  return {
    scene, camera,
    update: (time: number) => {
      const progress = clamp01(time / Math.max(1, duration));
      const approachT = smooth(progress / 0.22);
      const retreatT = smooth((progress - 0.22) / 0.40);
      const recoveryT = smooth((progress - 0.62) / 0.15);
      const actionT = smooth((progress - 0.77) / 0.23);

      // First he starts toward the goal, then stalls and folds back, before
      // finally straightening and committing to a forward walk.
      const approaching = walkingPose(lerp(-1.52, -0.66, approachT), time * 1.25);
      approaching.lean = 0.46;
      approaching.headTilt = -0.10;

      const slumped: Pose = {
        ...standingPose(lerp(-0.66, -1.18, retreatT), time),
        y: -0.16,
        lean: 1.05,
        headTilt: 0.72,
        leftElbow: [-0.46, 1.18],
        leftHand: [-0.27, 0.84],
        rightElbow: [0.42, 1.15],
        rightHand: [0.24, 0.82],
        leftKnee: [-0.42, 0.34],
        leftFoot: [-0.55, 0.12],
        rightKnee: [0.40, 0.34],
        rightFoot: [0.53, 0.12],
      };

      const recovered = standingPose(-1.18, time);
      recovered.lean = -0.08;
      recovered.headTilt = -0.06;

      const committed = walkingPose(1.35, Math.max(0, progress - 0.77) * duration * 5.4);
      committed.lean = 0.30;
      committed.headTilt = -0.08;

      let pose: Pose;
      if (progress < 0.22) {
        pose = approaching;
      } else if (progress < 0.62) {
        pose = mixPose(approaching, slumped, retreatT);
      } else if (progress < 0.77) {
        pose = mixPose(slumped, recovered, recoveryT);
      } else {
        pose = mixPose(recovered, committed, actionT);
      }
      applyPose(rig, pose, time);
    },
  };
}

function makeTimeComparisonScene(width: number, height: number, duration: number, motion: MotionPlan): StickmanSceneBundle {
  const {scene, camera} = makeBaseScene(width, height);
  const rig = makeRig(scene);
  rig.motion = motion;

  // A large book is the task: he opens it, abandons it, then returns to it.
  const desk = new THREE.Mesh(
    new THREE.BoxGeometry(1.72, 0.16, 0.62),
    new THREE.MeshStandardMaterial({color: "#46535c", roughness: 0.92}),
  );
  desk.position.set(0.25, 0.62, -0.22);
  scene.add(desk);
  [-0.45, 0.95].forEach((x) => {
    const leg = new THREE.Mesh(
      new THREE.BoxGeometry(0.12, 0.58, 0.42),
      new THREE.MeshStandardMaterial({color: "#34414a", roughness: 0.94}),
    );
    leg.position.set(x, 0.30, -0.25);
    scene.add(leg);
  });

  const book = new THREE.Group();
  const bookX = 0.20;
  const bookY = 1.18;
  const coverMaterial = new THREE.MeshStandardMaterial({color: "#87949d", roughness: 0.88});
  const pageMaterial = new THREE.MeshStandardMaterial({color: "#e5e0d3", roughness: 0.96});
  const spine = new THREE.Mesh(new THREE.BoxGeometry(0.09, 0.78, 0.10), coverMaterial);
  book.add(spine);

  const leftHinge = new THREE.Group();
  leftHinge.position.set(-0.045, 0, 0);
  const leftCover = new THREE.Mesh(new THREE.BoxGeometry(0.43, 0.74, 0.075), coverMaterial);
  leftCover.position.x = -0.22;
  leftHinge.add(leftCover);
  const leftPages = new THREE.Mesh(new THREE.BoxGeometry(0.39, 0.68, 0.045), pageMaterial);
  leftPages.position.set(-0.22, 0, 0.055);
  leftHinge.add(leftPages);
  book.add(leftHinge);

  const rightHinge = new THREE.Group();
  rightHinge.position.set(0.045, 0, 0);
  const rightCover = new THREE.Mesh(new THREE.BoxGeometry(0.43, 0.74, 0.075), coverMaterial);
  rightCover.position.x = 0.22;
  rightHinge.add(rightCover);
  const rightPages = new THREE.Mesh(new THREE.BoxGeometry(0.39, 0.68, 0.045), pageMaterial);
  rightPages.position.set(0.22, 0, 0.055);
  rightHinge.add(rightPages);
  book.add(rightHinge);

  const pageLines: any[] = [];
  const lineMaterial = new THREE.LineBasicMaterial({color: "#a6a49a"});
  for (let row = 0; row < 4; row += 1) {
    const y = 0.22 - row * 0.14;
    for (const side of [-1, 1]) {
      const x = side * 0.22;
      const geometry = new THREE.BufferGeometry().setFromPoints([
        new THREE.Vector3(x - 0.12, y, 0.086),
        new THREE.Vector3(x + 0.12, y, 0.086),
      ]);
      const line = new THREE.Line(geometry, lineMaterial);
      book.add(line);
      pageLines.push(line);
    }
  }
  book.position.set(bookX, bookY, 0.08);
  scene.add(book);

  const applyBookOpen = (amount: number, flip: number) => {
    const open = smooth(amount);
    leftHinge.rotation.y = -0.78 * open;
    rightHinge.rotation.y = 0.78 * open;
    rightHinge.rotation.z = Math.sin(flip * Math.PI) * 0.06;
  };

  const readingPose = (rootX: number, time: number, open: number, reach: number): Pose => {
    const pose = standingPose(rootX, time);
    pose.lean = 0.18 + reach * 0.18 + Math.sin(time * 2.2) * 0.025;
    pose.headTilt = -0.10 - open * 0.12;
    pose.leftKnee = [-0.28, 0.52 - reach * 0.10];
    pose.rightKnee = [0.25, 0.52 - reach * 0.10];
    pose.leftFoot = [-0.36, 0.12];
    pose.rightFoot = [0.34, 0.12];

    // Hands hold the outer lower corners of the open book; elbows remain bent.
    const leftWorldX = book.position.x - 0.40;
    const rightWorldX = book.position.x + 0.40;
    const handY = book.position.y - 0.12 + reach * 0.08;
    pose.leftHand = [leftWorldX - rootX, handY];
    pose.rightHand = [rightWorldX - rootX, handY];
    pose.leftElbow = [leftWorldX - rootX - 0.18, handY + 0.48];
    pose.rightElbow = [rightWorldX - rootX - 0.22, handY + 0.46];
    return pose;
  };

  return {
    scene, camera,
    update: (time: number) => {
      const progress = clamp01(time / Math.max(1, duration));
      const firstPhase = clamp01(progress / 0.28);
      const delayPhase = clamp01((progress - 0.28) / 0.44);
      const returnPhase = clamp01((progress - 0.72) / 0.28);

      // Initial practice: pull the book closer and open it to study.
      if (progress < 0.28) {
        const open = smooth((firstPhase - 0.12) / 0.58);
        const pull = smooth(firstPhase / 0.60);
        book.position.x = lerp(0.62, bookX, pull);
        book.position.y = bookY + Math.sin(pull * Math.PI) * 0.10;
        applyBookOpen(open, firstPhase);
        const rootX = lerp(-0.34, -0.20, pull);
        applyPose(rig, readingPose(rootX, time, open, 0.85), time);
        return;
      }

      // Decade of delay: the book closes, he walks away, and slumps.
      if (progress < 0.72) {
        const retreat = smooth(delayPhase / 0.28);
        const slump = smooth((delayPhase - 0.24) / 0.18);
        applyBookOpen(1 - smooth(delayPhase / 0.16), 0);
        book.position.set(bookX, bookY, 0.08);
        const walking = walkingPose(lerp(-0.50, -1.18, retreat),
          delayPhase * duration * 5.2);
        const slumped: Pose = {
          ...standingPose(-1.18, time),
          y: -0.06,
          lean: 0.98,
          headTilt: 0.70,
          leftElbow: [-0.42, 1.18], leftHand: [-0.30, 0.84],
          rightElbow: [0.40, 1.16], rightHand: [0.28, 0.82],
          leftKnee: [-0.42, 0.34], leftFoot: [-0.55, 0.12],
          rightKnee: [0.38, 0.34], rightFoot: [0.52, 0.12],
        };
        applyPose(rig, mixPose(walking, slumped, slump), time);
        return;
      }

      // Return to the work: he re-opens the book and resumes reading.
      const walkBack = smooth(returnPhase / 0.24);
      const open = smooth((returnPhase - 0.18) / 0.44);
      const rootX = lerp(-1.18, -0.50, walkBack);
      book.position.set(bookX, bookY, 0.08);
      applyBookOpen(open, returnPhase);
      const pose = returnPhase < 0.24
        ? walkingPose(rootX, returnPhase * duration * 5.5)
        : readingPose(-0.50, time, open, 0.9);
      applyPose(rig, pose, time);
    },
  };
}

function makeGuitarScene(width: number, height: number, duration: number, motion: MotionPlan): StickmanSceneBundle {
  const {scene, camera} = makeBaseScene(width, height);
  const rig = makeRig(scene);
  rig.motion = motion;
  const guitar = new THREE.Group();
  const guitarX = -0.05;
  const restingY = 0.96;
  const playingY = 1.62;
  guitar.position.set(guitarX, restingY, -0.20);
  const wood = new THREE.MeshStandardMaterial({color: "#9b6848", roughness: 0.82});
  const body = new THREE.Mesh(new THREE.SphereGeometry(0.55, 20, 16), wood);
  body.scale.set(0.66, 0.94, 0.22);
  guitar.add(body);
  const waist = new THREE.Mesh(new THREE.SphereGeometry(0.38, 18, 16), wood);
  waist.scale.set(0.78, 0.76, 0.2);
  waist.position.y = 0.28;
  guitar.add(waist);
  const neck = new THREE.Mesh(
    new THREE.BoxGeometry(0.16, 1.52, 0.13),
    new THREE.MeshStandardMaterial({color: "#5b493d", roughness: 0.72}),
  );
  neck.position.set(0.26, 0.73, 0.02);
  neck.rotation.z = -0.28;
  guitar.add(neck);
  const soundHole = new THREE.Mesh(
    new THREE.CircleGeometry(0.14, 20),
    new THREE.MeshBasicMaterial({color: "#172027"}),
  );
  soundHole.position.set(0, 0.02, 0.13);
  guitar.add(soundHole);
  const stringMaterial = new THREE.LineBasicMaterial({color: "#e2ddd0"});
  const strings: any[] = [];
  for (let index = 0; index < 6; index += 1) {
    const x = -0.12 + index * 0.048;
    const geometry = new THREE.BufferGeometry().setFromPoints([
      new THREE.Vector3(x, -0.50, 0.145),
      new THREE.Vector3(x + 0.07, 0.10, 0.145),
      new THREE.Vector3(0.26 + x * 0.20, 1.95, 0.145),
    ]);
    const string = new THREE.Line(geometry, stringMaterial);
    guitar.add(string);
    strings.push(string);
  }
  for (let index = 0; index < 5; index += 1) {
    const fret = new THREE.Mesh(
      new THREE.BoxGeometry(0.18, 0.023, 0.018),
      new THREE.MeshBasicMaterial({color: "#d5d3c9"}),
    );
    fret.position.set(0.26 + index * 0.025, 0.28 + index * 0.22, 0.16);
    fret.rotation.z = -0.28;
    guitar.add(fret);
  }
  scene.add(guitar);

  return {
    scene, camera,
    update: (time: number) => {
      const progress = clamp01(time / Math.max(1, duration));
      const lift = smooth(progress / 0.22);
      const finish = smooth((progress - 0.86) / 0.14);
      const playing = lift * (1 - finish * 0.72);
      const rootX = lerp(-0.72, -0.42, lift) + Math.sin(time * 1.8) * 0.055;
      const guitarY = lerp(restingY, playingY, lift);
      guitar.position.set(guitarX + (1 - lift) * 0.10, guitarY, -0.20);
      guitar.rotation.z = lerp(-0.22, 0, lift) + Math.sin(time * 1.7) * 0.035 * playing;

      // Two clear chord changes during the playing section; the wrist remains
      // on the fretboard rather than hovering beside the guitar.
      const chord = smooth(0.5 + 0.5 * Math.sin(progress * Math.PI * 3.2 - 0.8));
      const beat = Math.sin(time * 4.8);
      const strumEnvelope = playing * smooth((progress - 0.15) / 0.10);
      const strum = beat * strumEnvelope;
      const pose = standingPose(rootX, time);
      pose.x += Math.sin(time * 1.8) * 0.045;
      pose.y = Math.max(0, Math.sin(time * 3.6) * 0.055 * playing);
      pose.lean = 0.12 + Math.sin(time * 2.1) * 0.08 + Math.abs(strum) * 0.07;
      pose.headTilt = 0.10 + Math.sin(time * 2.6) * 0.08;
      pose.leftKnee = [-0.28, 0.53 + Math.max(0, Math.sin(time * 3.6)) * 0.12];
      pose.rightKnee = [0.26, 0.53 + Math.max(0, Math.cos(time * 3.6)) * 0.12];
      pose.leftFoot = [-0.38, 0.12 + Math.max(0, Math.sin(time * 3.6)) * 0.06];
      pose.rightFoot = [0.36, 0.12 + Math.max(0, Math.cos(time * 3.6)) * 0.06];

      // Left hand strums across the sound-hole band with an obvious forearm
      // sweep. The bent elbow follows rather than stretching from the shoulder.
      const strumWorldX = guitar.position.x + 0.02 + Math.abs(beat) * 0.07;
      const strumWorldY = guitarY - 0.02 + strum * 0.30;
      pose.leftElbow = [guitar.position.x - 0.28 - rootX, guitarY + 0.42 + strum * 0.10];
      pose.leftHand = [strumWorldX - rootX, strumWorldY];

      // Right hand presses the frets. Chord changes move it along the neck
      // while its elbow stays bent toward the character's chest.
      const fretWorldX = guitar.position.x + 0.31 + chord * 0.10;
      const fretWorldY = guitarY + 0.83 + chord * 0.22;
      pose.rightElbow = [guitar.position.x + 0.08 - rootX, guitarY + 0.76 + chord * 0.08];
      pose.rightHand = [fretWorldX - rootX, fretWorldY];

      // On the final beat the strumming arm lifts away and the character
      // straightens while keeping the instrument held in playing position.
      pose.leftHand = [
        lerp(pose.leftHand[0], guitar.position.x - rootX - 0.10, finish),
        lerp(pose.leftHand[1], 1.78, finish),
      ];
      pose.leftElbow = [
        lerp(pose.leftElbow[0], guitar.position.x - rootX - 0.20, finish),
        lerp(pose.leftElbow[1], 1.92, finish),
      ];
      applyPose(rig, pose, time);
      strings.forEach((string, index) => {
        string.position.y = strum * 0.08 * (index % 2 ? -1 : 1);
      });
    },
  };
}
function makeComplexityScene(width: number, height: number, duration: number, motion: MotionPlan): StickmanSceneBundle {
  const {scene, camera} = makeBaseScene(width, height);
  const rig = makeRig(scene);
  rig.motion = motion;
  const size = 0.62;
  const start = [[-0.28, 0.31], [0.34, 0.31], [-0.28, 0.93], [0.34, 0.93]];
  const end = [[-1.00, 0.31], [-0.45, 0.76], [0.00, 1.21], [0.45, 1.66]];
  const blocks = start.map((p, index) =>
    makeCube(scene, size, p[0], p[1], index % 2 ? "#9aa5ad" : "#7f8e99"),
  );

  const climbPath = [
    {x: -1.55, y: 0.00},
    {x: -1.00, y: 0.50},
    {x: -0.45, y: 0.95},
    {x: 0.00, y: 1.40},
    {x: 0.30, y: 1.85},
    {x: 0.40, y: 1.85},
  ];

  return {
    scene, camera,
    update: (time: number) => {
      const progress = clamp01(time / Math.max(1, duration));
      const separate = smooth((progress - 0.18) / 0.34);
      blocks.forEach((block, index) => {
        const from = new THREE.Vector3(start[index][0], start[index][1], -0.12);
        const to = new THREE.Vector3(end[index][0], end[index][1], -0.12);
        block.position.lerpVectors(from, to, separate);
        const outward = index % 2 === 0 ? -1 : 1;
        block.position.x += (1 - separate) * Math.sin(progress * Math.PI * 4 + index) * 0.035;
        block.rotation.z = outward * separate * 0.035;
      });

      if (progress < 0.18) {
        const approach = smooth(progress / 0.18);
        const pose = walkingPose(lerp(-1.72, -1.20, approach), time * 0.9);
        pose.lean = 0.18;
        applyPose(rig, pose, time);
        return;
      }

      if (progress < 0.56) {
        const pushAmount = smooth((progress - 0.18) / 0.38);
        const rootX = -1.20 + pushAmount * 0.06;
        const pose = standingPose(rootX, time);
        pose.lean = 0.98 + Math.sin(time * 5.5) * 0.06;
        pose.headTilt = -0.22;
        // Both palms press into the left face. The elbows stay flexed while
        // the torso and bent legs transfer weight into the obstacle.
        pose.leftElbow = [-0.94 - rootX, 1.72];
        pose.leftHand = [-0.42 - rootX, 1.34];
        pose.rightElbow = [-0.92 - rootX, 1.24];
        pose.rightHand = [-0.42 - rootX, 0.94];
        pose.leftKnee = [-0.42, 0.54];
        pose.leftFoot = [-0.50, 0.12];
        pose.rightKnee = [0.26, 0.48];
        pose.rightFoot = [0.18, 0.12];
        // Transfer body weight forward as the blocks separate.
        pose.x += pushAmount * 0.07;
        applyPose(rig, pose, time);
        return;
      }

      const climb = smooth((progress - 0.56) / 0.40);
      const pathPosition = climb * (climbPath.length - 1);
      const pathIndex = Math.min(climbPath.length - 2, Math.floor(pathPosition));
      const segmentProgress = smooth(pathPosition - pathIndex);
      const from = climbPath[pathIndex];
      const to = climbPath[pathIndex + 1];
      const rootX = lerp(from.x, to.x, segmentProgress);
      const baseY = lerp(from.y, to.y, segmentProgress);
      const gaitTime = Math.max(0, progress - 0.56) * duration * 3.2;
      const pose = walkingPose(rootX, gaitTime, baseY);
      pose.lean = 0.24 + Math.sin(gaitTime * 0.5) * 0.04;
      pose.headTilt = -0.08;
      const grabPhase = (climb * 4.4) % 1;
      const reachingRight = grabPhase < 0.5;
      const reachPulse = smooth((grabPhase % 0.5) / 0.32);
      const nextHandX = to.x - rootX + 0.12;
      const reachX = lerp(0.28, nextHandX, reachPulse);
      const reachY = lerp(1.36, 1.88, reachPulse);
      if (reachingRight) {
        pose.rightElbow = [0.34, 1.78];
        pose.rightHand = [reachX, reachY];
        pose.leftElbow = [-0.12, 1.72];
        pose.leftHand = [0.02, 1.34];
      } else {
        pose.leftElbow = [-0.34, 1.78];
        pose.leftHand = [reachX, reachY];
        pose.rightElbow = [0.14, 1.72];
        pose.rightHand = [0.10, 1.34];
      }
      if (climb > 0.92) {
        const success = smooth((climb - 0.92) / 0.08);
        pose.rightElbow = [0.10, 1.96];
        pose.rightHand = [lerp(0.24, 0.34, success), lerp(2.10, 2.42, success)];
        pose.leftElbow = [-0.30, 1.78];
        pose.leftHand = [-0.34, 1.44];
      }
      applyPose(rig, pose, time);
    },
  };
}

function makeLiftScene(width: number, height: number, duration: number, motion: MotionPlan): StickmanSceneBundle {
  const {scene, camera} = makeBaseScene(width, height);
  const rig = makeRig(scene);
  rig.motion = motion;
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
      applyPose(rig, pose, time);
    },
  };
}

export function makeStickmanScene(
  width: number, height: number, sceneData: Record<string, any>, sceneDuration = 5, sceneStart = 0,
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

  const motion = makeMotionPlan(sceneData, sceneDuration, sceneStart);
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
  if (hasComplexity) return makeComplexityScene(width, height, sceneDuration, motion);
  if (hasDelay && hasLearning) return makeTimeComparisonScene(width, height, sceneDuration, motion);
  if (hasDelay) return makeDelayScene(width, height, sceneDuration, motion);
  if (hasGuitar) return makeGuitarScene(width, height, sceneDuration, motion);
  if (isLift) return makeLiftScene(width, height, sceneDuration, motion);
  if (isWalk) return makeDelayScene(width, height, sceneDuration, motion);
  if (hasLearning) return makePracticeScene(width, height, sceneDuration, motion);
  return makePracticeScene(width, height, sceneDuration, motion);
}
