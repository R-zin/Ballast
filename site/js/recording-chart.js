// Three lanes, one per upstream, on a shared time axis. The slider below the chart is the real
// control: the pointer, the keyboard and the replay all move it.
import { RECORDING } from './recording.js';

const NAMES = ['19001', '19002', '19003'];
const EVENTS = [null, { from: 15, text: 'stops answering', short: 'shut off: no answers' }, { from: 9, text: 'returns errors', short: 'shut off: errors' }];
const NS = 'http://www.w3.org/2000/svg';
const LANE = 118;
const GAP = 38;
const LEFT = 58;
const TOP = 24;
const PEAK = 2700;
const END = RECORDING.at(-1)[0];

function element(name, attributes, text) {
  const node = document.createElementNS(NS, name);
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
  if (text !== undefined) node.textContent = text;
  return node;
}

const thousands = (value) => value.toLocaleString('en');

export function recordingChart({ plot, scrub, reading, replay, numbers, reducedMotion }) {
  let width = 0;
  let cursor;
  let dots;
  let playing = 0;
  const x = (seconds) => LEFT + (seconds / END) * (width - LEFT - 8);
  const base = (lane) => TOP + lane * (LANE + GAP) + LANE;
  const y = (lane, rate) => base(lane) - (rate / PEAK) * LANE;

  function build() {
    width = Math.max(plot.clientWidth, 300);
    const height = base(2) + 28;
    const narrow = width < 620;
    const svg = element('svg', { viewBox: `0 0 ${width} ${height}`, 'aria-hidden': 'true' });
    NAMES.forEach((name, lane) => {
      // Half-second bins in which the circuit was open, joined into spans.
      const spans = [];
      RECORDING.forEach(([time, , circuits]) => {
        if (circuits[lane] !== 'o') return;
        const last = spans.at(-1);
        if (last && time - last[1] < 0.8) last[1] = time;
        else spans.push([time - 0.5, time]);
      });
      for (const [from, to] of spans) {
        svg.append(element('rect', { class: 'shut', x: x(from), y: base(lane) - LANE, width: x(to) - x(from), height: LANE }));
        svg.append(element('path', { class: 'shut-edge', d: `M${x(from)} ${base(lane)}V${base(lane) - LANE}` }));
      }
      for (const rate of [0, 2500]) {
        svg.append(element('path', { class: 'grid', d: `M${LEFT} ${y(lane, rate)}H${width - 8}` }));
        svg.append(element('text', { x: LEFT - 8, y: y(lane, rate) + 4, 'text-anchor': 'end' }, thousands(rate)));
      }
      const points = RECORDING.map(([time, rates]) => `${x(time - 0.25).toFixed(1)} ${y(lane, rates[lane]).toFixed(1)}`);
      svg.append(element('path', { class: 'area', d: `M${x(0.25)} ${base(lane)}L${points.join('L')}V${base(lane)}Z` }));
      svg.append(element('path', { class: 'curve', d: `M${points.join('L')}` }));
      svg.append(element('text', { class: 'name', x: LEFT, y: base(lane) - LANE - 8 }, narrow ? name : `Upstream ${name}`));
      if (EVENTS[lane]) {
        const { from, text, short } = EVENTS[lane];
        const place = narrow ? { x: width - 8, 'text-anchor': 'end' } : { x: x(from) };
        svg.append(element('text', { class: 'shut-label', y: base(lane) - LANE - 8, ...place }, narrow ? short : `${text}, so ballast shuts it off`));
      }
    });
    for (const time of [0, 10, 20, 30]) {
      svg.append(element('text', { x: x(time), y: base(2) + 20, 'text-anchor': time ? 'middle' : 'start' }, `${time} s`));
    }
    cursor = element('path', { class: 'cursor', d: `M0 ${TOP - 4}V${base(2)}` });
    dots = NAMES.map(() => element('circle', { class: 'dot', r: 5 }));
    svg.append(cursor, ...dots);
    plot.replaceChildren(svg);
    show();
  }

  function show() {
    const [time, rates, circuits, retried, failed] = RECORDING[scrub.value];
    cursor.setAttribute('transform', `translate(${x(time - 0.25)} 0)`);
    dots.forEach((dot, lane) => {
      dot.setAttribute('cx', x(time - 0.25));
      dot.setAttribute('cy', y(lane, rates[lane]));
    });
    const shut = NAMES.filter((_, lane) => circuits[lane] === 'o');
    const total = thousands(rates.reduce((a, b) => a + b));
    const text = `${time.toFixed(1)} s: ${total} requests per second, ${retried} tried again so far, ${failed} failed${shut.length ? `, ${shut.join(' and ')} shut off` : ''}`;
    reading.textContent = text;
    scrub.setAttribute('aria-valuetext', text);
  }

  function play() {
    cancelAnimationFrame(playing);
    const began = performance.now();
    const seconds = 9;
    const frame = (now) => {
      const progress = Math.min((now - began) / 1000 / seconds, 1);
      scrub.value = Math.round(progress * (RECORDING.length - 1));
      show();
      if (progress < 1) playing = requestAnimationFrame(frame);
    };
    playing = requestAnimationFrame(frame);
  }

  const table = document.createElement('table');
  const head = table.createTHead().insertRow();
  for (const title of ['Second', ...NAMES, 'Shut off', 'Tried again so far', 'Failed so far']) {
    const cell = document.createElement('th');
    cell.scope = 'col';
    cell.textContent = title;
    head.append(cell);
  }
  const body = table.createTBody();
  RECORDING.filter((_, i) => i % 2).forEach(([time, rates, circuits, retried, failed]) => {
    const row = body.insertRow();
    const shut = NAMES.filter((_, lane) => circuits[lane] === 'o').join(', ') || 'none';
    for (const value of [time.toFixed(0), ...rates.map(thousands), shut, retried, failed]) row.insertCell().textContent = value;
  });
  numbers.append(table);

  const stop = () => cancelAnimationFrame(playing);
  scrub.addEventListener('input', () => { stop(); show(); });
  plot.addEventListener('pointermove', (event) => {
    stop();
    const box = plot.getBoundingClientRect();
    const seconds = ((event.clientX - box.left - LEFT) / (width - LEFT - 8)) * END;
    scrub.value = Math.max(0, Math.min(RECORDING.length - 1, Math.round(seconds * 2)));
    show();
  });
  replay.addEventListener('click', play);
  new ResizeObserver(() => { if (plot.clientWidth !== width) build(); }).observe(plot);
  build();
  if (!reducedMotion) {
    const seen = new IntersectionObserver((entries) => {
      if (!entries.at(-1).isIntersecting) return;
      seen.disconnect();
      play();
    }, { threshold: 0.6 });
    seen.observe(plot);
  }
}
