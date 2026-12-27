/* Reusable, topic-independent 2D interaction and kinematics primitives. */
(function (root) {
  "use strict";
  const clamp = (value, min, max) => Math.max(min, Math.min(max, value));
  function solveTwoBoneIK(origin, target, upperLength, lowerLength, bendDirection = 1) {
    const upper = Math.max(1, Number(upperLength) || 1);
    const lower = Math.max(1, Number(lowerLength) || 1);
    let dx = Number(target.x) - Number(origin.x);
    let dy = Number(target.y) - Number(origin.y);
    let requestedDistance = Math.hypot(dx, dy);
    if (!Number.isFinite(requestedDistance) || requestedDistance < 1e-6) {
      dx = 1; dy = 0; requestedDistance = 1;
    }
    const minReach = Math.abs(upper - lower) + 0.5;
    const maxReach = upper + lower - 0.5;
    const solvedDistance = clamp(requestedDistance, minReach, maxReach);
    const ratio = solvedDistance / requestedDistance;
    dx *= ratio; dy *= ratio;
    const along = (upper * upper - lower * lower + solvedDistance * solvedDistance) / (2 * solvedDistance);
    const height = Math.sqrt(Math.max(0, upper * upper - along * along));
    const ux = dx / solvedDistance, uy = dy / solvedDistance;
    const bend = Number(bendDirection) < 0 ? -1 : 1;
    const elbow = {
      x: origin.x + along * ux - bend * uy * height,
      y: origin.y + along * uy + bend * ux * height,
    };
    const solvedTarget = {x: origin.x + dx, y: origin.y + dy};
    const shoulder = Math.atan2(-(elbow.x - origin.x), elbow.y - origin.y) * 180 / Math.PI;
    const forearm = Math.atan2(-(solvedTarget.x - elbow.x), solvedTarget.y - elbow.y) * 180 / Math.PI;
    const elbowAngle = ((forearm - shoulder + 180) % 360 + 360) % 360 - 180;
    return {elbow, solvedTarget, shoulder, elbowAngle, requestedDistance, solvedDistance,
      reachError: Math.abs(requestedDistance - solvedDistance),
      reachable: requestedDistance <= maxReach && requestedDistance >= minReach};
  }
  function svgBounds(node) {
    if (!node || typeof node.getBBox !== "function" || typeof node.getCTM !== "function") return null;
    let box, matrix;
    try { box = node.getBBox(); matrix = node.getCTM(); } catch (_) { return null; }
    if (!box || !matrix || ![box.x,box.y,box.width,box.height].every(Number.isFinite)) return null;
    const svg = node.ownerSVGElement;
    if (!svg || typeof svg.createSVGPoint !== "function") return null;
    const corners = [[box.x,box.y],[box.x+box.width,box.y],
      [box.x,box.y+box.height],[box.x+box.width,box.y+box.height]].map(([x,y]) => {
      const point = svg.createSVGPoint(); point.x=x; point.y=y;
      const world = point.matrixTransform(matrix); return {x:world.x,y:world.y};
    });
    const xs=corners.map(p=>p.x), ys=corners.map(p=>p.y);
    const left=Math.min(...xs), right=Math.max(...xs), top=Math.min(...ys), bottom=Math.max(...ys);
    return {left,right,top,bottom,width:right-left,height:bottom-top,centerX:(left+right)/2,centerY:(top+bottom)/2};
  }
  function contactPoint(bounds, actorX, vertical=0.42) {
    if (!bounds) return null;
    const fromLeft = Number(actorX) <= bounds.centerX;
    return {x:fromLeft?bounds.left:bounds.right,
      y:bounds.top+clamp(vertical,0.12,0.88)*bounds.height, side:fromLeft?"left":"right"};
  }
  function distanceToRect(point,bounds) {
    if(!point||!bounds)return Infinity;
    const dx=Math.max(bounds.left-point.x,0,point.x-bounds.right);
    const dy=Math.max(bounds.top-point.y,0,point.y-bounds.bottom);
    return Math.hypot(dx,dy);
  }
  function responseForBounds(bounds) {
    const width=Math.max(1,Number(bounds&&bounds.width)||1);
    const height=Math.max(1,Number(bounds&&bounds.height)||1);
    const mass=clamp(Math.sqrt(width*height)/100,0.55,4.8);
    return {mass,travel:clamp(240/mass,30,180)};
  }
  function easeInOut(value) { const t=clamp(Number(value)||0,0,1); return t*t*(3-2*t); }
  function evaluateInteraction(action,metrics={}) {
    const kind=String(action||"").toLowerCase(), targetId=String(metrics.targetId||"");
    if(!targetId)return {ok:false,failureLayer:"scene_plan",reason:"physical action has no resolved target"};
    const contact=Number(metrics.contactRatio)||0, travel=Number(metrics.objectTravelPx)||0;
    const vertical=Number(metrics.objectVerticalTravelPx)||0, actorTravel=Number(metrics.actorTravelPx)||0;
    if(["push","push_away","pull"].includes(kind)){
      if(travel<18)return {ok:false,failureLayer:"renderer",reason:"target object did not respond to applied force"};
      if(contact<0.12)return {ok:false,failureLayer:"renderer",reason:"hands did not maintain visible contact during the interaction"};
      if(actorTravel<3)return {ok:false,failureLayer:"renderer",reason:"character body did not transfer weight during the interaction"};
      if((Number(metrics.footDriftPx)||0)>12)return {ok:false,failureLayer:"renderer",reason:"planted feet slid during the interaction"};
    }else if(["pick_up","lift"].includes(kind)){
      if(vertical<14&&travel<14)return {ok:false,failureLayer:"renderer",reason:"held object did not visibly move with the character"};
      if(contact<0.08)return {ok:false,failureLayer:"renderer",reason:"grip was not maintained while the object moved"};
    }else if(kind==="carry"&&contact<0.08){
      return {ok:false,failureLayer:"renderer",reason:"carried object was not attached to the character"};
    }
    return {ok:true,failureLayer:"none",reason:""};
  }
  const api=Object.freeze({clamp,solveTwoBoneIK,svgBounds,contactPoint,distanceToRect,responseForBounds,easeInOut,evaluateInteraction});
  root.LoveItInteractionPhysics=api;
  if(typeof module!=="undefined"&&module.exports)module.exports=api;
})(typeof window!=="undefined"?window:globalThis);
