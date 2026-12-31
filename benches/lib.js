// Shared by the k6 scripts: addresses, regression limits, and the Markdown report.

export const PROXY = 'http://127.0.0.1:18080';
export const ADMIN = 'http://127.0.0.1:19090';
export const UPSTREAMS = [19001, 19002, 19003].map((port) => `http://127.0.0.1:${port}`);
export const TRENDS = ['med', 'p(95)', 'p(99)', 'max'];

// Results of an earlier run to compare with, written by handleSummary below. A path from the
// environment is relative to the working directory, not to this file, hence run.sh passes an
// absolute one.
export function previous(script) {
  return __ENV.BASE ? JSON.parse(open(`${__ENV.BASE}/${script}.json`)) : null;
}

// How much worse than `before` still counts as noise. Both conditions guard against a different
// false alarm: a ratio alone would fail 0.3 ms becoming 0.5 ms, a difference alone would be
// meaningless at 200 ms.
export function latencyLimit(before, ceiling, { ratio, ms }) {
  return before === undefined ? ceiling : Math.min(ceiling, Math.max(before * ratio, before + ms));
}
export function errorLimit(before, ceiling, slack) {
  return before === undefined ? ceiling : Math.min(ceiling, before + slack);
}

// `rows` is a list of [label, metric, statistic, unit]. Writes a Markdown table for people and a JSON
// file for the next comparison, and marks every row whose threshold failed.
export function report(script, title, notes, rows, data, base) {
  const values = {};
  const lines = rows.map(([label, metric, statistic, unit]) => {
    const found = data.metrics[metric];
    const value = found ? found.values[statistic] : undefined;
    const key = `${metric}|${statistic}`;
    values[key] = value;
    const limits = Object.entries((found && found.thresholds) || {})
      // Lower bounds like `count>0` only guard against an empty run. As a limit they would confuse.
      .filter(([rule]) => rule.startsWith(statistic) && !rule.includes('>'));
    const failed = limits.some(([, result]) => !result.ok);
    const limit = limits.length ? limits.map(([rule]) => format(Number(rule.replace(/^[^<>=]*[<>=]+/, '')), unit)).join() : '';
    const cells = [label, format(value, unit)];
    if (base) cells.push(format(base[key], unit));
    return `| ${[...cells, limit, limits.length ? (failed ? '❌' : '✅') : ''].join(' | ')} |`;
  });
  const checks = data.root_group.checks.filter((check) => check.fails > 0).map((check) => `❌ ${check.name}`);
  const head = ['', 'This run', ...(base ? ['Before'] : []), 'Limit', ''];
  const markdown = [
    `### ${title}`, '', ...notes, '',
    `| ${head.join(' | ')} |`, `|${head.map((_, i) => (i ? '--:' : ':--')).join('|')}|`, ...lines, '', ...checks, '',
  ].join('\n');
  const files = __ENV.OUT ? {
    [`${__ENV.OUT}/${script}.md`]: markdown,
    [`${__ENV.OUT}/${script}.json`]: JSON.stringify(values, null, 2),
  } : {};
  return { stdout: `\n${markdown}`, ...files };
}

// k6's JavaScript engine has no locale support, so toLocaleString cannot do this.
export function thousands(value) {
  return String(Math.round(value)).replace(/\B(?=(\d{3})+$)/g, ',');
}

function format(value, unit) {
  if (value === undefined || Number.isNaN(value)) return '–';
  if (unit === 'ms') return `${value.toFixed(2)} ms`;
  if (unit === '%') return `${(value * 100).toFixed(3)}%`;
  return `${thousands(value)}${unit}`;
}
