// Draws the comparison from the table under it, so that each number is on the page only once.
// The bars are a race. In the first chart they all run for the same time, and the faster proxy gets
// further. In the second, each one runs for as long as its clients waited, slowed down 20 times.

const RUN_MS = 1600;
const SLOWED = 20;

const number = (cell) => Number(cell.textContent.replace(/[^\d.]/g, ''));

function element(name, className, text = '') {
  const node = document.createElement(name);
  node.className = className;
  node.textContent = text;
  return node;
}

export function trials({ section, reducedMotion }) {
  const fleet = [...section.querySelectorAll('tbody tr')].map((row) => ({ row, name: row.querySelector('th').textContent, nodes: [row] }));

  section.querySelectorAll('.bars').forEach((list) => {
    const { key, unit = '' } = list.dataset;
    for (const { row, name, nodes } of fleet) {
      const cell = row.querySelector(`[data-key="${key}"]`);
      const item = element('li', name === 'ballast' ? 'is-ballast' : '');
      const track = element('span', 'bars__track');
      track.append(element('i', ''), element('span', 'bars__value', cell.textContent + unit));
      item.append(element('b', '', name), track);
      item.style.setProperty('--share', number(cell) / list.dataset.most);
      item.style.setProperty('--run', `${unit ? number(cell) * SLOWED : RUN_MS}ms`);
      list.append(item);
      nodes.push(item);
    }
    if (reducedMotion) return;
    list.classList.add('is-waiting');
    const seen = new IntersectionObserver((entries) => {
      if (!entries.at(-1).isIntersecting) return;
      seen.disconnect();
      list.classList.remove('is-waiting');
    }, { threshold: 0.6 });
    seen.observe(list);
  });

  // Pointing at a proxy in one place picks it out in all of them.
  for (const { nodes } of fleet) {
    const mark = (on) => nodes.forEach((node) => node.classList.toggle('is-on', on));
    for (const node of nodes) {
      node.addEventListener('pointerenter', () => mark(true));
      node.addEventListener('pointerleave', () => mark(false));
    }
  }
}
