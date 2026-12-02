"""Cosmic processing visual (Three.js / WebGL) and the live stage tracker that sits under it.

The galaxy is purely decorative and runs entirely in the browser (one iframe, mounted once per
processing run), so it costs the Spark job nothing. Everything that carries information - which
stage is running, what it is doing, how many stages are done - is drawn by ``StageTracker`` from
the events that ``fablake.profiling.process_dataset`` emits at each real processing step.
There are no timers and no simulated percentages.
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

import streamlit as st
import streamlit.components.v1 as stc

from components import ui

_THREE = Path(__file__).resolve().parent.parent / "assets" / "vendor" / "three.min.js"
HEIGHT = 360


@lru_cache(maxsize=1)
def _three_js() -> str:
    try:
        return _THREE.read_text()
    except OSError:
        return ""  # the scene script detects the missing library and shows the CSS fallback


_SCENE = r"""
<style>
  html,body{margin:0;height:100%;background:#05060f;overflow:hidden;font-family:Inter,system-ui,sans-serif}
  #wrap{position:relative;width:100%;height:100%;border-radius:12px;overflow:hidden;
        background:radial-gradient(ellipse at 50% 55%,#1a0f3a 0%,#0a0820 45%,#04050d 100%)}
  canvas{display:block}
  #title{position:absolute;left:0;right:0;bottom:18px;text-align:center;pointer-events:none;color:#e9e4ff}
  #title .t{font-size:13px;letter-spacing:.32em;text-transform:uppercase;font-weight:600;
            text-shadow:0 0 18px rgba(160,120,255,.9)}
  #title .s{font-size:12px;color:#a9a3d6;margin-top:6px;letter-spacing:.04em}
  #fallback{display:none;position:absolute;inset:0;align-items:center;justify-content:center}
  #fallback .core{width:120px;height:120px;border-radius:50%;
    background:radial-gradient(circle,#fff 0%,#c9a8ff 12%,#7b4dff 35%,rgba(60,40,160,.0) 70%);
    animation:pulse 2.4s ease-in-out infinite;box-shadow:0 0 80px 30px rgba(120,80,255,.35)}
  #fallback .ring{position:absolute;width:260px;height:260px;border-radius:50%;border:1px solid rgba(150,130,255,.45);
    animation:spin 9s linear infinite;border-top-color:#9bd0ff}
  @keyframes pulse{0%,100%{transform:scale(.92);opacity:.85}50%{transform:scale(1.06);opacity:1}}
  @keyframes spin{to{transform:rotate(360deg)}}
</style>
<div id="wrap">
  <div id="fallback"><div class="ring"></div><div class="core"></div></div>
  <div id="title"><div class="t">Processing</div><div class="s">__LABEL__</div></div>
</div>
<script>__THREE__</script>
<script>
(function(){
  const wrap = document.getElementById('wrap');
  function fallback(){ document.getElementById('fallback').style.display='flex'; }
  if (typeof THREE === 'undefined') { fallback(); return; }
  let renderer;
  try {
    renderer = new THREE.WebGLRenderer({antialias:true, alpha:false, powerPreference:'low-power'});
  } catch (e) { fallback(); return; }
  const W = () => wrap.clientWidth, H = () => wrap.clientHeight;
  renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 1.5));
  renderer.setSize(W(), H());
  renderer.setClearColor(0x04050d, 1);
  wrap.insertBefore(renderer.domElement, wrap.firstChild);

  const scene = new THREE.Scene();
  scene.fog = new THREE.FogExp2(0x05060f, 0.018);
  const camera = new THREE.PerspectiveCamera(55, W()/H(), 0.1, 400);
  camera.position.set(0, 14, 30);

  // soft round sprite texture shared by all particle systems
  function glowTexture(stops){
    const c = document.createElement('canvas'); c.width = c.height = 128;
    const g = c.getContext('2d'), gr = g.createRadialGradient(64,64,0,64,64,64);
    stops.forEach(s => gr.addColorStop(s[0], s[1]));
    g.fillStyle = gr; g.fillRect(0,0,128,128);
    const t = new THREE.CanvasTexture(c); return t;
  }
  const dot = glowTexture([[0,'rgba(255,255,255,1)'],[0.25,'rgba(255,255,255,.85)'],[0.6,'rgba(255,255,255,.18)'],[1,'rgba(255,255,255,0)']]);
  const add = {transparent:true, depthWrite:false, blending:THREE.AdditiveBlending, vertexColors:true, map:dot};

  const galaxy = new THREE.Group(); scene.add(galaxy);
  galaxy.rotation.x = -0.32;

  // ---- spiral galaxy (4 arms) ----
  const N = 16000, arms = 4, R = 16;
  const gp = new Float32Array(N*3), gc = new Float32Array(N*3);
  const inner = new THREE.Color('#ffe9ff'), mid = new THREE.Color('#9b5cff'), outer = new THREE.Color('#2f6bff');
  for (let i=0;i<N;i++){
    const r = Math.pow(Math.random(), 1.6) * R;
    const branch = (i % arms) / arms * Math.PI * 2;
    const spin = r * 0.55;
    const sc = Math.pow(Math.random(), 3) * (Math.random()<.5?1:-1) * (0.35 + r*0.09);
    const sy = Math.pow(Math.random(), 3) * (Math.random()<.5?1:-1) * (0.6 - r*0.02);
    const sz = Math.pow(Math.random(), 3) * (Math.random()<.5?1:-1) * (0.35 + r*0.09);
    gp[i*3] = Math.cos(branch+spin)*r + sc;
    gp[i*3+1] = sy;
    gp[i*3+2] = Math.sin(branch+spin)*r + sz;
    const t = r / R;
    const col = t < 0.35 ? inner.clone().lerp(mid, t/0.35) : mid.clone().lerp(outer, (t-0.35)/0.65);
    gc[i*3]=col.r; gc[i*3+1]=col.g; gc[i*3+2]=col.b;
  }
  const gGeo = new THREE.BufferGeometry();
  gGeo.setAttribute('position', new THREE.BufferAttribute(gp,3));
  gGeo.setAttribute('color', new THREE.BufferAttribute(gc,3));
  const gMat = new THREE.PointsMaterial(Object.assign({size:0.16, sizeAttenuation:true, opacity:0.95}, add));
  galaxy.add(new THREE.Points(gGeo, gMat));

  // ---- pulsing core ----
  const coreTex = glowTexture([[0,'rgba(255,255,255,1)'],[0.12,'rgba(255,230,255,.95)'],[0.35,'rgba(170,110,255,.55)'],[0.7,'rgba(70,60,220,.12)'],[1,'rgba(0,0,0,0)']]);
  const core = new THREE.Sprite(new THREE.SpriteMaterial({map:coreTex, blending:THREE.AdditiveBlending, depthWrite:false, transparent:true}));
  core.scale.set(9,9,1); galaxy.add(core);
  const halo = new THREE.Sprite(new THREE.SpriteMaterial({map:coreTex, color:0x6a4dff, blending:THREE.AdditiveBlending, depthWrite:false, transparent:true, opacity:.45}));
  halo.scale.set(22,22,1); galaxy.add(halo);

  // ---- nebula clouds ----
  const nebColors = ['#7a3cff','#3d5bff','#b04dff','#2a8bff','#8f5bff','#d24dff'];
  const nebulae = [];
  for (let i=0;i<14;i++){
    const c = new THREE.Color(nebColors[i % nebColors.length]);
    const tex = glowTexture([[0,`rgba(${c.r*255|0},${c.g*255|0},${c.b*255|0},.55)`],[0.5,`rgba(${c.r*255|0},${c.g*255|0},${c.b*255|0},.15)`],[1,'rgba(0,0,0,0)']]);
    const s = new THREE.Sprite(new THREE.SpriteMaterial({map:tex, blending:THREE.AdditiveBlending, depthWrite:false, transparent:true, opacity:.5}));
    const a = Math.random()*Math.PI*2, r = 5 + Math.random()*14;
    s.position.set(Math.cos(a)*r, (Math.random()-.5)*4, Math.sin(a)*r);
    const k = 10 + Math.random()*14; s.scale.set(k,k,1);
    s.userData = {base:s.material.opacity, ph:Math.random()*6.28};
    galaxy.add(s); nebulae.push(s);
  }

  // ---- orbital rings + energy streams ----
  const rings = [], streams = [];
  [[19, 0.9, 0.25, '#8a6bff'], [23, -0.5, 1.1, '#3fa2ff'], [27, 0.35, -0.7, '#c06bff']].forEach((d, k) => {
    const g = new THREE.Group(); g.rotation.set(d[1], 0, d[2]); scene.add(g);
    const pts = []; for (let i=0;i<=256;i++){ const a=i/256*Math.PI*2; pts.push(new THREE.Vector3(Math.cos(a)*d[0],0,Math.sin(a)*d[0])); }
    const line = new THREE.Line(new THREE.BufferGeometry().setFromPoints(pts),
      new THREE.LineBasicMaterial({color:d[3], transparent:true, opacity:.28, blending:THREE.AdditiveBlending}));
    g.add(line);
    const M = 90, sp = new Float32Array(M*3), scol = new Float32Array(M*3), col = new THREE.Color(d[3]);
    for (let i=0;i<M;i++){ const f = 1 - i/M; scol[i*3]=col.r*f+0.4*f; scol[i*3+1]=col.g*f+0.3*f; scol[i*3+2]=col.b*f+0.3*f; }
    const sg = new THREE.BufferGeometry(); sg.setAttribute('position', new THREE.BufferAttribute(sp,3)); sg.setAttribute('color', new THREE.BufferAttribute(scol,3));
    const pts2 = new THREE.Points(sg, new THREE.PointsMaterial(Object.assign({size:0.55, opacity:1}, add)));
    g.add(pts2);
    rings.push(g); streams.push({geo:sg, r:d[0], speed:(0.55 + k*0.18)*(k%2?-1:1), off:Math.random()*6.28, n:M});
  });

  // ---- starfield + dust ----
  const S = 2600, sp = new Float32Array(S*3), sc = new Float32Array(S*3), tw = new Float32Array(S);
  for (let i=0;i<S;i++){
    const r = 60 + Math.random()*120, th = Math.random()*Math.PI*2, ph = Math.acos(2*Math.random()-1);
    sp[i*3]=r*Math.sin(ph)*Math.cos(th); sp[i*3+1]=r*Math.cos(ph); sp[i*3+2]=r*Math.sin(ph)*Math.sin(th);
    const b = 0.5 + Math.random()*0.5, blue = Math.random()<.3;
    sc[i*3]=b*(blue?.7:1); sc[i*3+1]=b*(blue?.8:.95); sc[i*3+2]=b; tw[i]=Math.random()*6.28;
  }
  const sGeo = new THREE.BufferGeometry(); sGeo.setAttribute('position', new THREE.BufferAttribute(sp,3)); sGeo.setAttribute('color', new THREE.BufferAttribute(sc,3));
  const stars = new THREE.Points(sGeo, new THREE.PointsMaterial(Object.assign({size:0.7, opacity:.9}, add)));
  scene.add(stars);
  const D = 1400, dp = new Float32Array(D*3), dc = new Float32Array(D*3);
  for (let i=0;i<D;i++){ dp[i*3]=(Math.random()-.5)*70; dp[i*3+1]=(Math.random()-.5)*26; dp[i*3+2]=(Math.random()-.5)*70; dc[i*3]=.45; dc[i*3+1]=.35; dc[i*3+2]=.8; }
  const dGeo = new THREE.BufferGeometry(); dGeo.setAttribute('position', new THREE.BufferAttribute(dp,3)); dGeo.setAttribute('color', new THREE.BufferAttribute(dc,3));
  const dust = new THREE.Points(dGeo, new THREE.PointsMaterial(Object.assign({size:0.12, opacity:.55}, add)));
  scene.add(dust);

  // ---- supernova bursts ----
  const novae = [];
  function supernova(){
    const K = 420, p = new Float32Array(K*3), v = [], c = new Float32Array(K*3);
    const a = Math.random()*Math.PI*2, r = 4 + Math.random()*12;
    const o = new THREE.Vector3(Math.cos(a)*r, (Math.random()-.5)*2, Math.sin(a)*r);
    const hue = Math.random()<.5 ? new THREE.Color('#c9a0ff') : new THREE.Color('#8fd0ff');
    for (let i=0;i<K;i++){
      const d = new THREE.Vector3(Math.random()-.5, Math.random()-.5, Math.random()-.5).normalize().multiplyScalar(2 + Math.random()*4);
      v.push(d); p[i*3]=o.x; p[i*3+1]=o.y; p[i*3+2]=o.z; c[i*3]=hue.r; c[i*3+1]=hue.g; c[i*3+2]=hue.b;
    }
    const g = new THREE.BufferGeometry(); g.setAttribute('position', new THREE.BufferAttribute(p,3)); g.setAttribute('color', new THREE.BufferAttribute(c,3));
    const m = new THREE.PointsMaterial(Object.assign({size:0.32, opacity:1}, add));
    const pts = new THREE.Points(g, m); galaxy.add(pts);
    const flash = new THREE.Sprite(new THREE.SpriteMaterial({map:coreTex, color:hue, blending:THREE.AdditiveBlending, depthWrite:false, transparent:true}));
    flash.position.copy(o); flash.scale.set(1,1,1); galaxy.add(flash);
    novae.push({pts, g, m, v, o, flash, age:0});
  }

  // ---- loop ----
  const clock = new THREE.Clock(); let next = 1.2, running = true;
  document.addEventListener('visibilitychange', () => { running = !document.hidden; if (running) { clock.getDelta(); tick(); } });
  function tick(){
    if (!running) return;
    requestAnimationFrame(tick);
    const dt = Math.min(clock.getDelta(), 0.05), t = clock.elapsedTime;
    galaxy.rotation.y += dt * 0.12;
    const pulse = 1 + Math.sin(t*2.2)*0.08 + Math.sin(t*5.3)*0.025;
    core.scale.set(9*pulse, 9*pulse, 1); halo.material.opacity = 0.38 + Math.sin(t*1.4)*0.1;
    nebulae.forEach(n => { n.material.opacity = n.userData.base * (0.75 + 0.25*Math.sin(t*0.6 + n.userData.ph)); });
    rings.forEach((g,i) => { g.rotation.y += dt * (0.05 + i*0.03) * (i%2?-1:1); });
    streams.forEach(s => {
      const pos = s.geo.attributes.position.array;
      for (let i=0;i<s.n;i++){ const a = s.off + t*s.speed - i*0.012*Math.sign(s.speed); pos[i*3]=Math.cos(a)*s.r; pos[i*3+1]=Math.sin(t*3+i*.2)*0.15; pos[i*3+2]=Math.sin(a)*s.r; }
      s.geo.attributes.position.needsUpdate = true;
    });
    const col = sGeo.attributes.color.array;
    for (let i=0;i<S;i+=7){ const b = 0.55 + 0.45*Math.sin(t*2 + tw[i]); col[i*3]=b; col[i*3+1]=b; col[i*3+2]=b; }
    sGeo.attributes.color.needsUpdate = true;
    stars.rotation.y -= dt*0.004; dust.rotation.y += dt*0.03;
    if (t > next) { supernova(); next = t + 2.2 + Math.random()*2.5; }
    for (let k=novae.length-1;k>=0;k--){
      const n = novae[k]; n.age += dt;
      const p = n.g.attributes.position.array;
      for (let i=0;i<n.v.length;i++){ p[i*3]=n.o.x+n.v[i].x*n.age; p[i*3+1]=n.o.y+n.v[i].y*n.age; p[i*3+2]=n.o.z+n.v[i].z*n.age; }
      n.g.attributes.position.needsUpdate = true;
      n.m.opacity = Math.max(0, 1 - n.age/1.8);
      const fs = n.age < .25 ? 1 + n.age*40 : Math.max(0, 11 - (n.age-.25)*8); n.flash.scale.set(fs,fs,1);
      if (n.age > 1.8){ galaxy.remove(n.pts); galaxy.remove(n.flash); n.g.dispose(); n.m.dispose(); n.flash.material.dispose(); novae.splice(k,1); }
    }
    camera.position.x = Math.sin(t*0.08)*30; camera.position.z = Math.cos(t*0.08)*30;
    camera.position.y = 12 + Math.sin(t*0.21)*3; camera.lookAt(0,0,0);
    renderer.render(scene, camera);
  }
  window.addEventListener('resize', () => { renderer.setSize(W(), H()); camera.aspect = W()/H(); camera.updateProjectionMatrix(); });
  tick();
})();
</script>
"""


def galaxy(label: str) -> None:
    """Render the animated galaxy. Call it inside a placeholder so it can be removed when work ends."""
    # only the escaped label is interpolated; everything else is this module's own markup + vendored three.js
    html = _SCENE.replace("__LABEL__", ui.esc(label)).replace("__THREE__", _three_js().replace("</script", "<\\/script"))
    if hasattr(st, "iframe"):
        st.iframe(html, height=HEIGHT)
    else:  # Streamlit < 1.50
        stc.html(html, height=HEIGHT)


class StageTracker:
    """Renders the 9 processing stages from real pipeline events into one ``st.empty`` slot."""

    def __init__(self, slot, stages: list[str]):
        self.slot, self.stages, self.last = slot, stages, None
        self.render({"status": "running", "index": -1, "detail": "Starting Spark…", "fraction": 0.0,
                     "stages": [{"label": s, "state": "pending", "seconds": None} for s in stages],
                     "elapsed": 0.0})

    def __call__(self, ev: dict) -> None:
        self.render(ev)

    def render(self, ev: dict) -> None:
        self.last = ev
        done = sum(s["state"] == "done" for s in ev["stages"])
        rows = []
        for i, s in enumerate(ev["stages"]):
            secs = f'{s["seconds"]:.1f}s' if s["seconds"] is not None and s["state"] != "pending" else ""
            sub = (f'<div class="cs-detail">{ui.esc(ev.get("detail", ""))}</div>'
                   if s["state"] in ("active", "failed") and ev.get("detail") else "")
            rows.append(f'<div class="cs-row {s["state"]}"><span class="cs-dot">{i + 1}</span>'
                        f'<div class="cs-text"><div class="cs-label">{ui.esc(s["label"])}</div>{sub}</div>'
                        f'<span class="cs-time">{secs}</span></div>')
        status = {"running": "Running", "done": "Complete", "failed": "Failed"}[ev["status"]]
        pct = ev["fraction"] * 100
        self.slot.markdown(
            f'<div class="cs-panel {ev["status"]}"><div class="cs-head"><span class="cs-status">{status}</span>'
            f'<span class="cs-count">{done} / {len(self.stages)} stages · {ev.get("elapsed", 0):.1f}s</span></div>'
            f'<div class="cs-bar"><span style="width:{pct:.1f}%"></span></div>'
            f'<div class="cs-list">{"".join(rows)}</div></div>', unsafe_allow_html=True)


def processing_view(label: str, stages: list[str]):
    """Mount the galaxy + tracker; returns (tracker, clear) where clear() removes both."""
    anim, track = st.empty(), st.empty()
    with anim.container():
        galaxy(label)
    tracker = StageTracker(track, stages)

    def clear(keep_tracker: bool = False):
        anim.empty()
        if not keep_tracker:
            track.empty()
    return tracker, clear
