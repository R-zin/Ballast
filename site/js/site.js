import { Hull } from './hull.js';
import { recordingChart } from './recording-chart.js';
import { trials } from './trials.js';

const $ = (selector) => document.querySelector(selector);
const $$ = (selector) => [...document.querySelectorAll(selector)];
const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)').matches;

/* ------------------------------------------------------------------ the hull */

const MODES = ['healthy', 'slow', 'failing'];
// Until a visitor takes over, the scene tells its own story: [second, upstream, mode].
const STORY = [[5, 2, 'failing'], [13, 2, 'healthy'], [20, 0, 'slow'], [30, 0, 'healthy']];
const STORY_SECONDS = 38;

const log = $('#log');
const pause = $('#pause');
const tanks = $$('[data-upstream]');
let storyFrom = 0;
let nextScene = 0;
let shownAt = 0;

const hull = new Hull($('#scene'), { reducedMotion, onFrame: update });

function setMode(i, mode) {
  hull.sim.upstreams[i].mode = mode;
  tanks[i].dataset.mode = mode;
  tanks[i].querySelector('span').textContent = mode;
}

function update({ sim, angle, time }) {
  if (storyFrom !== null) {
    const second = time - storyFrom;
    if (nextScene < STORY.length && second >= STORY[nextScene][0]) setMode(...STORY[nextScene++].slice(1));
    if (second >= STORY_SECONDS) [storyFrom, nextScene] = [time, 0];
  }
  if (time - shownAt < 0.15) return;
  shownAt = time;
  const degrees = Math.abs((angle * 180) / Math.PI).toFixed(1);
  $('#heel').textContent = `${degrees}°`;
  $('#failed').textContent = sim.served ? `${Math.round((100 * sim.failed) / sim.served)}%` : '0%';
  const text = describe(sim);
  if (log.textContent !== text) log.textContent = text;
}

function describe({ upstreams, adaptive }) {
  const broken = upstreams.filter(({ mode }) => mode === 'failing');
  const slow = upstreams.filter(({ mode }) => mode === 'slow');
  const list = (some) => some.map(({ name }) => name).join(' and ');
  if (broken.length === 3) return adaptive ? 'All three are failing. No balancer can save this ship.' : 'All three are failing, and so is every request.';
  if (!adaptive) {
    if (broken.length) return `Round robin still gives ${list(broken)} its full share. Those requests fail.`;
    if (slow.length) return `Round robin keeps feeding ${list(slow)}, so requests pile up there.`;
    return 'Round robin deals requests out in turn. That is fine while everyone is healthy.';
  }
  const shut = broken.filter(({ circuit }) => circuit === 'open');
  const probing = broken.filter(({ circuit }) => circuit === 'half-open');
  if (shut.length) return `${list(shut)} failed five times in a row, so ballast shut it off.`;
  if (probing.length) return `ballast sends ${list(probing)} a request or two, to see if it has recovered.`;
  if (broken.length) return `${list(broken)} returns errors. ballast tries those requests again on another upstream.`;
  if (slow.length === 3) return 'All three are slow. There is nowhere faster to go.';
  if (slow.length) return `${list(slow)} got slow. New requests go to the faster upstreams.`;
  if (upstreams.some(({ circuit }) => circuit !== 'closed')) return 'It works again. ballast tests it before trusting it.';
  return 'All upstreams are healthy, and the load is even.';
}

function takeOver() {
  if (storyFrom !== null) {
    storyFrom = null;
    // From here on the text describes what the visitor did, so screen readers should hear it.
    log.setAttribute('aria-live', 'polite');
  }
  if (!wanted) setRunning(true);
}

function cycle(i) {
  takeOver();
  setMode(i, MODES[(MODES.indexOf(hull.sim.upstreams[i].mode) + 1) % MODES.length]);
}

tanks.forEach((button, i) => button.addEventListener('click', () => cycle(i)));
$('#scene').addEventListener('tank', ({ detail }) => cycle(detail));
$$('[name="mode"]').forEach((radio) => radio.addEventListener('change', () => {
  takeOver();
  hull.sim.setAdaptive(radio.value === 'ballast');
  hull.sim.served = 0;
  hull.sim.failed = 0;
}));
$('#traffic').addEventListener('input', ({ target }) => {
  takeOver();
  hull.sim.rate = Number(target.value);
  target.setAttribute('aria-valuetext', target.value < 9 ? 'light' : target.value < 18 ? 'medium' : 'heavy');
});

let wanted = !reducedMotion;
let visible = true;
function setRunning(running) {
  wanted = running;
  pause.setAttribute('aria-pressed', String(!running));
  pause.textContent = running ? 'Pause' : 'Play';
  apply();
}
function apply() {
  if (wanted && visible && !document.hidden) hull.start();
  else hull.stop();
}
pause.addEventListener('click', () => setRunning(!wanted));
// One call can report leaving and coming back, so only the last entry counts.
new IntersectionObserver((entries) => { visible = entries.at(-1).isIntersecting; apply(); }).observe($('#scene'));
document.addEventListener('visibilitychange', apply);
setRunning(wanted);
document.fonts.ready.then(() => { if (!wanted) hull.draw(); });

/* ------------------------------------------------------------------ the dive */

const rail = $('.rail');
const railLinks = $$('.rail a');
const sections = railLinks.map((link) => $(link.getAttribute('href')));
const pipe = $('.pipe');
const stations = $$('.pipe article');
const plimsoll = $('#plimsoll');
let queued = false;

function dive() {
  queued = false;
  const middle = innerHeight * 0.55;
  document.body.classList.toggle('is-under', $('.hero').getBoundingClientRect().bottom < innerHeight * 0.35);

  const tops = sections.map((section) => section.getBoundingClientRect().top);
  const current = Math.max(0, tops.findLastIndex((top) => top <= middle));
  railLinks.forEach((link, i) => (i === current ? link.setAttribute('aria-current', 'true') : link.removeAttribute('aria-current')));
  const link = railLinks[current];
  const height = sections[current].offsetHeight;
  const within = Math.max(0, Math.min(1, (middle - tops[current]) / height));
  rail.querySelector('.rail__marker').style.transform = `translateY(${link.offsetTop + link.offsetHeight * within}px)`;

  const box = pipe.getBoundingClientRect();
  const flow = reducedMotion ? 1 : Math.max(0, Math.min(1, (middle - box.top) / box.height));
  pipe.style.setProperty('--flow', flow);
  pipe.style.setProperty('--drop', `${flow * box.height}px`);
  stations.forEach((station) => station.classList.toggle('is-open', reducedMotion || station.getBoundingClientRect().top < middle + 8));

  const mark = plimsoll.getBoundingClientRect();
  const fill = Math.max(0, Math.min(1, (innerHeight - mark.top) / (innerHeight * 0.5 + mark.height * 0.5)));
  plimsoll.style.setProperty('--fill', reducedMotion ? 1 : fill);
}
const queue = () => {
  if (!queued) requestAnimationFrame(dive);
  queued = true;
};
addEventListener('scroll', queue, { passive: true });
addEventListener('resize', queue);
dive();

if (!reducedMotion) {
  const canvas = document.createElement('canvas');
  canvas.className = 'specks';
  canvas.setAttribute('aria-hidden', 'true');
  document.body.append(canvas);
  const context = canvas.getContext('2d');
  const foam = getComputedStyle(document.documentElement).getPropertyValue('--foam');
  const specks = Array.from({ length: 34 }, () => ({ x: Math.random(), y: Math.random(), size: 0.7 + Math.random() * 1.7, speed: 0.4 + Math.random() }));
  let scrolled = scrollY;
  const drift = (now) => {
    requestAnimationFrame(drift);
    const top = $('.hero').getBoundingClientRect().bottom;
    if (top > innerHeight) return;
    if (canvas.width !== innerWidth || canvas.height !== innerHeight) [canvas.width, canvas.height] = [innerWidth, innerHeight];
    const moved = scrollY - scrolled;
    scrolled = scrollY;
    context.clearRect(0, 0, canvas.width, canvas.height);
    context.fillStyle = foam;
    for (const speck of specks) {
      speck.y = (speck.y - (moved * 0.35 * speck.speed) / innerHeight - speck.speed * 0.00012 + 2) % 1;
      const x = (speck.x + Math.sin(now / 4000 + speck.x * 40) * 0.006) * canvas.width;
      const y = speck.y * canvas.height;
      if (y < top + 10) continue;
      context.globalAlpha = 0.12 + speck.size * 0.09;
      context.beginPath();
      context.arc(x, y, speck.size, 0, Math.PI * 2);
      context.fill();
    }
  };
  requestAnimationFrame(drift);
}

/* --------------------------------------------------------------- the details */

recordingChart({ plot: $('#plot'), scrub: $('#scrub'), reading: $('#reading'), replay: $('#replay'), numbers: $('#numbers'), reducedMotion });
trials({ section: $('#trials'), reducedMotion });

const lines = $$('[data-line]');
lines.filter((node) => node.matches('tr')).forEach((row) => {
  const mark = (on) => lines.forEach((node) => node.classList.toggle('is-on', on && node.dataset.line === row.dataset.line));
  row.addEventListener('pointerenter', () => mark(true));
  row.addEventListener('pointerleave', () => mark(false));
});

$$('[data-copy]').forEach((button) => button.addEventListener('click', async () => {
  try {
    await navigator.clipboard.writeText(button.previousElementSibling.textContent);
    button.textContent = 'Copied';
  } catch {
    getSelection().selectAllChildren(button.previousElementSibling);
    button.textContent = 'Selected';
  }
  setTimeout(() => { button.textContent = 'Copy'; }, 1600);
}));
