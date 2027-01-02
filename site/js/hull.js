// Draws the hero: sky, water, and a ship's cross-section whose three tanks are upstreams.
// Every request is a brass dot. What makes the hull lean is trouble: requests that take too long, and
// errors. Work that is simply getting done weighs next to nothing, so a hull with one tank shut off
// floats upright.
import { Sim } from './sim.js';

const TANKS = [
  { left: -204, right: -72, middle: -136, side: -1 },
  { left: -64, right: 64, middle: 0, side: 0 },
  { left: 72, right: 204, middle: 136, side: 1 },
];
const TANK_TOP = 34;
const TANK_FLOOR = 146;
const DECK = -112;
const FULL = 22; // Requests that fill a tank to the brim.
const OVERDUE_SECONDS = 2.2; // Slower than any healthy response.
const FALL_SECONDS = 0.5;
const PIPE_SECONDS = 0.35;
const RETRY_SECONDS = 0.6;
const DOT = 6;

const hullPath = new Path2D('M-236 -128 L-228 20 C-226 104 -186 158 -96 164 L-14 166 L0 178 L14 166 L96 164 C186 158 226 104 228 20 L236 -128 Z');
const holdPath = new Path2D('M-216 -112 L-210 20 C-208 92 -174 142 -92 147 L92 147 C174 142 208 92 210 20 L216 -112 Z');

// The point at `t` (0 to 1) of the way along a path.
function along(path, t) {
  if (t >= 1) return path.at(-1);
  const lengths = path.slice(1).map((p, i) => Math.hypot(p[0] - path[i][0], p[1] - path[i][1]));
  let left = t * lengths.reduce((a, b) => a + b);
  let i = 0;
  while (i < lengths.length - 1 && left > lengths[i]) left -= lengths[i++];
  const part = lengths[i] ? Math.min(left / lengths[i], 1) : 1;
  return [path[i][0] + (path[i + 1][0] - path[i][0]) * part, path[i][1] + (path[i + 1][1] - path[i][1]) * part];
}

export class Hull {
  constructor(canvas, { reducedMotion, onFrame }) {
    this.canvas = canvas;
    this.context = canvas.getContext('2d');
    this.onFrame = onFrame;
    this.reduced = reducedMotion;
    this.sim = new Sim(['9001', '9002', '9003']);
    this.dots = new Map();
    this.fades = [];
    this.fill = [0, 0, 0];
    this.flood = [0, 0, 0];
    this.overdue = [0, 0, 0];
    this.angle = 0;
    this.spin = 0;
    this.sink = 0;
    this.wheel = 0;
    this.time = 0;
    this.surface = [];
    this.held = null;
    this.running = false;
    this.slots = TANKS.map((tank) => this.tankSlots(tank));
    const style = getComputedStyle(document.documentElement);
    this.color = (name) => style.getPropertyValue(`--${name}`).trim();
    this.palette = Object.fromEntries(['sky-low', 'sun', 'sea-far', 'sea-surface', 'sea-upper', 'sea-mid', 'sea-deep', 'ink', 'ink-soft', 'foam', 'foam-soft', 'brass', 'brass-bright', 'brass-dark', 'red-lead', 'red-bright', 'line'].map((name) => [name, this.color(name)]));
    new ResizeObserver(() => this.resize()).observe(canvas);
    this.resize();
    this.listen();
  }

  // Where dots rest in a tank, from the floor up, leaving out places outside the curved hull.
  tankSlots({ left, right }) {
    const slots = [];
    const step = DOT * 2 + 3;
    for (let y = TANK_FLOOR - DOT - 3; y > TANK_TOP + DOT; y -= step) {
      const count = Math.floor((right - left - 6) / step);
      const start = (left + right) / 2 - ((count - 1) * step) / 2;
      for (let i = 0; i < count; i++) {
        const x = start + i * step;
        const room = [[-DOT - 2, 0], [DOT + 2, 0], [-DOT, DOT + 2], [DOT, DOT + 2]];
        if (room.every(([dx, dy]) => this.context.isPointInPath(holdPath, x + dx, y + dy))) slots.push([x, y]);
      }
    }
    return slots;
  }

  resize() {
    const { clientWidth: width, clientHeight: height } = this.canvas;
    const ratio = Math.min(devicePixelRatio || 1, 2);
    this.canvas.width = Math.round(width * ratio);
    this.canvas.height = Math.round(height * ratio);
    this.ratio = ratio;
    this.width = width;
    this.height = height;
    const wide = width >= 992;
    this.scale = wide ? Math.min(width / 1240, height / 870, 1.35) : Math.min((width - 24) / 480, 1);
    this.x = wide ? width * 0.71 : width / 2;
    // Below the text on narrow screens, the stylesheet leaves this much room for the ship.
    this.canvas.parentElement.style.setProperty('--ship', `${Math.round(270 * this.scale)}px`);
    this.level = document.querySelector('.hero__air').offsetHeight;
    this.drop = wide ? 330 : 90;
    const count = Math.ceil(width / 12) + 2;
    this.surface = Array.from({ length: count }, () => ({ y: 0, v: 0 }));
    if (!this.running) this.draw();
  }

  listen() {
    const at = (event) => {
      const box = this.canvas.getBoundingClientRect();
      return [event.clientX - box.left, event.clientY - box.top];
    };
    const local = ([x, y]) => {
      const dx = (x - this.x) / this.scale;
      const dy = (y - this.level) / this.scale - this.sink;
      const cos = Math.cos(-this.angle);
      const sin = Math.sin(-this.angle);
      return [dx * cos - dy * sin, dx * sin + dy * cos];
    };
    const inside = (point) => this.context.isPointInPath(hullPath, ...local(point));
    // isPointInPath applies the current transform, so tests run with the identity.
    const test = (fn) => (event) => {
      this.context.setTransform(1, 0, 0, 1, 0, 0);
      fn(event, at(event));
    };
    this.canvas.addEventListener('pointerdown', test((event, point) => {
      if (!inside(point)) return this.splash(point[0], 9);
      this.held = { from: point[0], angle: this.angle, moved: false, local: local(point) };
      this.canvas.setPointerCapture(event.pointerId);
    }));
    this.canvas.addEventListener('pointermove', test((event, point) => {
      if (this.held) {
        const dx = point[0] - this.held.from;
        if (Math.abs(dx) > 5) this.held.moved = true;
        this.held.target = Math.max(-0.5, Math.min(0.5, this.held.angle + dx / (320 * this.scale)));
      } else {
        this.canvas.style.cursor = inside(point) ? 'grab' : '';
        if (Math.abs(point[1] - this.level) < 60) this.splash(point[0], Math.min(2.5, Math.abs(event.movementX) / 8));
      }
    }));
    const release = () => {
      if (!this.held) return;
      const { moved, local: [x, y] } = this.held;
      this.held = null;
      const tank = TANKS.findIndex((t) => x > t.left && x < t.right && y > TANK_TOP - 20 && y < TANK_FLOOR + 10);
      if (!moved && tank >= 0) this.canvas.dispatchEvent(new CustomEvent('tank', { detail: tank }));
    };
    this.canvas.addEventListener('pointerup', release);
    this.canvas.addEventListener('pointercancel', release);
  }

  splash(x, strength) {
    if (this.reduced) return;
    const column = this.surface[Math.round(x / 12)];
    if (column) column.v += strength;
  }

  start() {
    if (this.running) return;
    this.running = true;
    this.last = performance.now();
    const frame = (now) => {
      const elapsed = Math.min((now - this.last) / 1000, 0.05);
      this.last = now;
      this.advance(elapsed);
      this.draw();
      this.onFrame(this);
      this.frame = requestAnimationFrame(frame);
    };
    this.frame = requestAnimationFrame(frame);
  }

  stop() {
    this.running = false;
    cancelAnimationFrame(this.frame);
  }

  advance(dt) {
    this.time += dt;
    for (const event of this.sim.step(dt)) this.animate(event);
    for (const dot of this.dots.values()) dot.age += dt;
    this.fades = this.fades.filter((fade) => (fade.age += dt) < fade.life);

    const late = [0, 0, 0];
    for (const { to, start } of this.sim.requests) late[to] += this.sim.now - start > OVERDUE_SECONDS;
    let torque = 0;
    this.sim.upstreams.forEach((upstream, i) => {
      const ease = 1 - Math.exp(-dt * 4);
      this.fill[i] += (Math.min(upstream.inFlight / FULL, 1) - this.fill[i]) * ease;
      this.flood[i] += (Math.min(upstream.recentErrors / 9, 1) - this.flood[i]) * ease;
      this.overdue[i] += (Math.min(late[i] / FULL, 1) - this.overdue[i]) * ease;
      torque += TANKS[i].side * (this.fill[i] * 0.06 + this.overdue[i] * 0.75 + this.flood[i] * 0.6);
    });
    const depth = this.fill.concat(this.flood).reduce((a, b) => a + b) * 13;
    this.sink += (depth - this.sink) * (1 - Math.exp(-dt * 2));

    const target = Math.max(-0.33, Math.min(0.33, torque * 0.5));
    if (this.held?.target !== undefined) {
      this.spin = (this.held.target - this.angle) * 9;
      this.angle += this.spin * dt;
    } else if (this.reduced) {
      this.angle += (target - this.angle) * (1 - Math.exp(-dt * 3));
    } else {
      const slope = (this.waterAt(this.x + 120) - this.waterAt(this.x - 120)) / 240;
      this.spin += ((target + slope * 0.3 - this.angle) * 7 - this.spin * 1.7) * dt;
      this.angle += this.spin * dt;
    }
    if (!this.reduced) this.ripple(dt);
  }

  animate(event) {
    if (event.type === 'refused') return;
    const { request } = event;
    if (event.type === 'sent') {
      this.wheel += 0.5;
      const taken = new Set([...this.dots.values()].filter((dot) => dot.to === request.to).map((dot) => dot.slot));
      let slot = 0;
      while (taken.has(slot)) slot += 1;
      const dot = { to: request.to, slot, age: 0, from: (Math.random() - 0.5) * (this.drop + 90) };
      if (request.tried >= 0) Object.assign(dot, { tried: request.tried, left: this.left });
      this.dots.set(request.id, dot);
    } else {
      const dot = this.dots.get(request.id);
      this.dots.delete(request.id);
      if (!dot) return;
      this.left = this.place(dot); // Where a second try sets off from.
      this.fades.push({ at: this.left, ok: request.ok, age: 0, life: request.ok ? 0.5 : 0.9 });
    }
  }

  // A row of springs. Each column is pulled level, and pulled along by its neighbours.
  ripple(dt) {
    const columns = this.surface;
    const roll = this.spin * 26 * dt * 60;
    for (const side of [-1, 1]) {
      const column = columns[Math.round((this.x + side * 236 * this.scale) / 12)];
      if (column) column.v += side * roll * 0.5;
    }
    const steps = Math.max(1, Math.round(dt / (1 / 120)));
    for (let step = 0; step < steps; step++) {
      for (let i = 0; i < columns.length; i++) {
        const left = columns[i - 1]?.y ?? columns[i].y;
        const right = columns[i + 1]?.y ?? columns[i].y;
        columns[i].v += (left + right - 2 * columns[i].y) * 0.16 - columns[i].y * 0.006;
        columns[i].v *= 0.985;
      }
      for (const column of columns) column.y = Math.max(-42, Math.min(42, column.y + column.v * 0.5));
    }
  }

  waterAt(x, layer = 0) {
    const t = this.reduced ? 0 : this.time;
    const swell = Math.sin(x * 0.0062 + t * 0.9 + layer * 2.1) * 7 + Math.sin(x * 0.013 - t * 1.25 + layer) * 3.4 + Math.sin(x * 0.027 + t * 1.9) * 1.4;
    const i = Math.max(0, Math.min(this.surface.length - 2, x / 12));
    const low = Math.floor(i);
    const local = this.surface[low].y + (this.surface[low + 1].y - this.surface[low].y) * (i - low);
    return swell + (layer ? local * 0.35 : local);
  }

  // Where a dot is, in hull coordinates.
  place(dot) {
    const { middle } = TANKS[dot.to];
    const rest = this.slots[dot.to][Math.min(dot.slot, this.slots[dot.to].length - 1)];
    if (this.reduced) return rest;
    if (dot.left) {
      const from = TANKS[dot.tried].middle;
      return along([dot.left, [from, TANK_TOP], [from, -14], [middle, -14], [middle, TANK_TOP], rest], dot.age / RETRY_SECONDS);
    }
    if (dot.age < FALL_SECONDS) {
      const t = dot.age / FALL_SECONDS;
      return [dot.from * (1 - t), DECK - 16 - this.drop * (1 - t * t)];
    }
    return along([[0, DECK - 16], [0, -58], [middle, -14], [middle, TANK_TOP], rest], (dot.age - FALL_SECONDS) / PIPE_SECONDS);
  }

  draw() {
    const { context: c, palette, width, height } = this;
    const wide = width >= 992;
    c.setTransform(this.ratio, 0, 0, this.ratio, 0, 0);
    c.clearRect(0, 0, width, height);

    c.fillStyle = palette.sun;
    c.beginPath();
    c.arc(this.x + (wide ? 40 : 0), this.level - (wide ? 60 : 20) * this.scale, (wide ? 265 : 205) * this.scale, 0, Math.PI * 2);
    c.fill();

    this.water(1, palette['sea-far'], 1, -11);
    this.water(0, null, 1, 3);
    this.inHull(() => this.shell());
    this.water(0, null, 0.24, 0);
    this.inHull(() => this.hold());
  }

  water(layer, color, alpha, lift) {
    const { context: c, palette, width, height } = this;
    c.beginPath();
    c.moveTo(-20, height);
    for (let x = -20; x <= width + 20; x += 10) c.lineTo(x, this.level + lift + this.waterAt(x, layer));
    c.lineTo(width + 20, height);
    c.closePath();
    if (color) {
      c.fillStyle = color;
      c.fill();
      return;
    }
    const gradient = c.createLinearGradient(0, this.level, 0, height);
    gradient.addColorStop(0, palette['sea-surface']);
    gradient.addColorStop(0.55, palette['sea-upper']);
    gradient.addColorStop(1, palette['sea-upper']);
    c.globalAlpha = alpha;
    c.fillStyle = gradient;
    c.fill();
    c.globalAlpha = 1;
    c.beginPath();
    for (let x = -20; x <= width + 20; x += 10) c.lineTo(x, this.level + this.waterAt(x, layer));
    c.strokeStyle = palette.foam;
    c.lineWidth = 2.5;
    c.stroke();
  }

  inHull(draw) {
    const { context: c } = this;
    c.save();
    c.translate(this.x, this.level);
    c.scale(this.scale, this.scale);
    c.translate(0, this.sink);
    c.rotate(this.angle);
    draw();
    c.restore();
  }

  shell() {
    const { context: c, palette } = this;
    c.save();
    c.clip(hullPath);
    c.fillStyle = palette.ink;
    c.fillRect(-260, -140, 520, 330);
    c.fillStyle = palette['red-lead'];
    c.fillRect(-260, 4, 520, 190);
    c.fillStyle = palette.foam;
    c.fillRect(-260, 0, 520, 5);
    c.restore();
    // Rails, and the hatch that requests fall into.
    c.strokeStyle = palette.ink;
    c.lineWidth = 4;
    c.beginPath();
    for (const side of [-1, 1]) {
      c.moveTo(side * 234, -128);
      c.lineTo(side * 238, -160);
      c.lineTo(side * 150, -160);
      c.lineTo(side * 150, -128);
      c.moveTo(side * 194, -160);
      c.lineTo(side * 194, -128);
    }
    c.stroke();
    c.fillStyle = palette.brass;
    c.beginPath();
    c.moveTo(-44, -158);
    c.lineTo(44, -158);
    c.lineTo(20, -126);
    c.lineTo(-20, -126);
    c.fill();
  }

  hold() {
    const { context: c, palette, sim } = this;
    c.fillStyle = palette['sea-deep'];
    c.fill(holdPath);

    // Pipes, with the regulator that decides where each request goes.
    c.lineJoin = 'round';
    c.lineCap = 'round';
    for (const [stroke, lineWidth] of [[palette['brass-dark'], 20], [palette['sea-deep'], 14]]) {
      c.strokeStyle = stroke;
      c.lineWidth = lineWidth;
      c.beginPath();
      c.moveTo(0, DECK - 14);
      c.lineTo(0, -58);
      for (const { middle } of TANKS) {
        c.moveTo(0, -58);
        c.lineTo(middle, -14);
        c.lineTo(middle, TANK_TOP);
      }
      c.stroke();
    }
    c.lineCap = 'butt';

    TANKS.forEach((tank, i) => this.tank(tank, i, sim.upstreams[i]));

    for (const dot of this.dots.values()) {
      this.dot(this.place(dot), palette['brass-bright'], 1, DOT);
    }
    for (const { at, ok, age, life } of this.fades) {
      const t = age / life;
      this.dot([at[0], at[1] - (this.reduced ? 0 : t * 46)], ok ? palette.foam : palette['red-bright'], 1 - t, DOT + (ok ? 0 : t * 5));
    }

    c.save();
    c.translate(0, -58);
    c.fillStyle = palette['sea-deep'];
    c.strokeStyle = palette.brass;
    c.lineWidth = 7;
    c.beginPath();
    c.arc(0, 0, 21, 0, Math.PI * 2);
    c.fill();
    c.stroke();
    if (!this.reduced) c.rotate(this.wheel);
    c.beginPath();
    c.moveTo(-33, 0);
    c.lineTo(33, 0);
    c.stroke();
    c.restore();
  }

  tank({ left, right, middle }, i, upstream) {
    const { context: c, palette } = this;
    c.save();
    c.clip(holdPath);
    c.beginPath();
    c.rect(left, TANK_TOP, right - left, TANK_FLOOR - TANK_TOP + 6);
    c.fillStyle = palette['sea-upper'];
    c.fill();
    c.clip();
    // Liquid stays level while the hull rolls around it.
    const surface = (level, color, alpha) => {
      if (level < 0.01) return;
      c.save();
      c.translate(middle, TANK_FLOOR + 6 - level * (TANK_FLOOR - TANK_TOP));
      c.rotate(-this.angle - this.spin * 0.12);
      c.globalAlpha = alpha;
      c.fillStyle = color;
      c.fillRect(-200, 0, 400, 260);
      c.restore();
    };
    surface(this.fill[i], palette['brass-dark'], 1);
    surface(this.flood[i], palette['red-lead'], 0.9);
    c.restore();

    const shut = upstream.circuit === 'open';
    const probing = upstream.circuit === 'half-open';
    c.strokeStyle = shut ? palette['red-bright'] : probing ? palette['brass-bright'] : palette['foam-soft'];
    c.lineWidth = shut || probing ? 9 : 4;
    c.beginPath();
    if (shut) {
      c.moveTo(middle - 20, TANK_TOP - 5);
      c.lineTo(middle + 20, TANK_TOP - 5);
    } else {
      const gap = probing ? 7 : 12;
      c.moveTo(middle - 24, TANK_TOP - 3);
      c.lineTo(middle - gap, TANK_TOP - 3);
      c.moveTo(middle + gap, TANK_TOP - 3);
      c.lineTo(middle + 24, TANK_TOP - 3);
    }
    c.stroke();
    c.fillStyle = shut ? palette['red-bright'] : palette.foam;
    c.font = '600 14px "Martian Mono", monospace';
    c.textAlign = 'center';
    c.fillText(upstream.name, middle + (i === 0 ? -44 : i === 2 ? 44 : 46), TANK_TOP - 13);
  }

  dot([x, y], color, alpha, radius) {
    const { context: c } = this;
    c.globalAlpha = alpha;
    c.fillStyle = color;
    c.beginPath();
    c.arc(x, y, radius, 0, Math.PI * 2);
    c.fill();
    c.globalAlpha = 1;
  }
}
