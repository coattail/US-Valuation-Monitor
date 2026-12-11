import {applyWsjIndexPolicy,WSJ_INDEX_PRICES} from '../packages/data-pipeline/src/wsj-index-policy.ts';
import {loadIndexPublicationInputs} from '../packages/data-pipeline/src/index-publication.mjs';
import { appendFile, readFile, readdir } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { lastCompletedSession, tradingDates, VALUATION_SESSION_EVIDENCE_START } from '../packages/data-pipeline/src/market-calendar.ts';
import { applyEtfTtmPricePolicy, applyEtfPbPricePolicy, ETF_TTM_SYMBOLS, ETF_PB_SYMBOLS } from '../packages/data-pipeline/src/etf-ttm-policy.ts';
import { reconstructDramTtm } from '../packages/data-pipeline/src/dram-ttm-reconstruction.ts';
import { forwardPlan, applyIndexForwardPolicy } from '../packages/data-pipeline/src/index-forward-policy.ts';
import {applySp500PbPolicy} from '../packages/data-pipeline/src/sp500-pb-policy.ts';
import { hasDatedYahooValuation } from '../packages/data-pipeline/src/yahoo-valuation-policy.mjs';

export function findMissingSessions(series, target, since = '2026-09-18') {
  const present = new Set(series.points.map(p => p.date));
  const first = series.points[0]?.date || since;
  return tradingDates(first > since ? first : since, target).filter(date => !present.has(date));
}
export async function validateFreshness(kind, target = lastCompletedSession(), {
  dataDir = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../data/standardized'),
  deferLatest = false,
} = {}) {
  if (!['index', 'company'].includes(kind)) throw new Error('Expected index or company');
  const dir = path.join(dataDir, `${kind}-series`);
  const files = (await readdir(dir)).filter(f => f.endsWith('.json'));
  const expectedCount = kind === 'index' ? 21 : 100;
  if (files.length !== expectedCount) throw new Error(`${kind}: expected ${expectedCount} series, found ${files.length}`);
  const problems = [];
  const pending = [];
  const historicalCoverage = new Map();
  let awaitingProviderCount = 0;
  let etfCloses, metrics, forwardInputs, pbInputs, wsjPrices;
  if (kind === 'index') {
    etfCloses = JSON.parse(await readFile(path.join(dir, '../etf-ttm-closes.json'), 'utf8'));
    metrics = JSON.parse(await readFile(path.join(dir, '../index-yahoo-daily-metrics.json'), 'utf8'));
    try { forwardInputs = JSON.parse(await readFile(path.join(dir,'../index-forward-inputs.json'),'utf8')); }
    catch(error) { if(error.code !== 'ENOENT') throw error; }
  } else {
    metrics = JSON.parse(await readFile(path.join(dataDir, 'company-yahoo-daily-metrics.json'), 'utf8'));
  }
  for (const file of files) {
    const series = JSON.parse(await readFile(path.join(dir, file), 'utf8'));
    if (kind === 'company' && series.valuationStatus === 'awaiting-provider' && !series.points?.length && series.latestEarnings?.sourceUrl) {
      awaitingProviderCount += 1;
      console.warn(`[freshness] ${series.symbol}: financials updated; valuation publication awaiting provider`);
      continue;
    }
    let missing = findMissingSessions(series, target);
    if (kind === 'company') {
      const observations = new Map((metrics.symbols[series.symbol] || []).map(row => [row.date, row]));
      const latestPublished = series.points.at(-1)?.date || '';
      missing = missing.filter(date => {
        // Yahoo's current observations cannot be reconstructed after a missed
        // capture. Keep gaps visible and fail if evidence exists but was lost.
        if (date < VALUATION_SESSION_EVIDENCE_START || date >= latestPublished ||
            hasDatedYahooValuation(observations.get(date))) return true;
        historicalCoverage.set(date, (historicalCoverage.get(date) || 0) + 1);
        return false;
      });
    }
    if (deferLatest && missing.at(-1) === target) {
      missing.pop();
      pending.push(series.symbol);
    }
    if (missing.length) problems.push(`${series.symbol}: ${missing.join(', ')}`);
    if(kind === 'index' && series.id === 'sp500') {
      try {
        pbInputs ??= JSON.parse(await readFile(path.join(dataDir,'sp500-pb-inputs.json'),'utf8'));
        const expected = applySp500PbPolicy(series.points,pbInputs);
        const stale = series.points.filter((point,i) => point.pb !== expected[i].pb || JSON.stringify(point.pb_basis) !== JSON.stringify(expected[i].pb_basis));
        if(stale.length) problems.push(`SPY: inconsistent PB on ${stale.map(row => row.date).join(', ')}`);
      } catch(error) {problems.push(`SPY PB: ${error.message}`);}
    }
    if (kind === 'index' && ETF_TTM_SYMBOLS.has(series.symbol)) {
      try {
        let expected = applyEtfTtmPricePolicy(series.points, metrics.symbols[series.symbol] || [], etfCloses.symbols[series.symbol] || []);
        if(series.id === 'dram' && series.points.at(-1)?.date >= '2026-10-23') expected = reconstructDramTtm(expected,metrics.symbols.DRAM || [],etfCloses.symbols.DRAM || []);
        const stale = series.points.filter((point, i) => point.pe_ttm !== expected[i].pe_ttm ||
          JSON.stringify(point.pe_ttm_estimate) !== JSON.stringify(expected[i].pe_ttm_estimate) ||
          JSON.stringify(point.pe_ttm_snapshot) !== JSON.stringify(expected[i].pe_ttm_snapshot));
        if (stale.length) problems.push(`${series.symbol}: stale TTM values/provenance on ${stale.map(row => row.date).join(', ')}`);
      } catch (error) { problems.push(`${series.symbol}: ${error.message}`); }
    }
    if (kind === 'index' && ETF_PB_SYMBOLS.has(series.symbol)) {
      try {
        const expected = applyEtfPbPricePolicy(series.points,metrics.symbols[series.symbol] || [],etfCloses.symbols[series.symbol] || []);
        if (series.points.some((point,i) => point.pb !== expected[i].pb)) problems.push(`${series.symbol}: stale PB values`);
      } catch(error) { problems.push(`${series.symbol}: ${error.message}`); }
    }
    if (kind === 'index' && WSJ_INDEX_PRICES[series.id]) {
      try {
        wsjPrices ??= (await loadIndexPublicationInputs(dataDir)).prices;
        const expected = applyWsjIndexPolicy(series.points,series.id,metrics.symbols[series.symbol] || [],wsjPrices[series.id]);
        if (series.points.some((point,i) => ['pe_ttm','pe_forward'].some(metric => point[metric] !== expected[i][metric] ||
          JSON.stringify(point[`${metric}_estimate`]) !== JSON.stringify(expected[i][`${metric}_estimate`])))) problems.push(`${series.symbol}: stale WSJ-based PE`);
      } catch(error) { problems.push(`${series.symbol}: ${error.message}`); }
    } else if(kind === 'index' && forwardPlan(series)) {
      try {
        const inputs = forwardInputs?.indices?.[series.id];
        if(!inputs) throw new Error('missing forward reconciliation inputs');
        const expected = applyIndexForwardPolicy(series.points,metrics.symbols[series.symbol] || [],inputs,forwardPlan(series).weekly);
        const stale = series.points.filter((point,i)=>point.pe_forward !== expected[i].pe_forward ||
          JSON.stringify(point.pe_forward_estimate) !== JSON.stringify(expected[i].pe_forward_estimate) ||
          JSON.stringify(point.pe_forward_snapshot) !== JSON.stringify(expected[i].pe_forward_snapshot));
        if(stale.length) problems.push(`${series.symbol}: stale Forward PE on ${stale.map(row=>row.date).join(', ')}`);
      } catch(error) { problems.push(`${series.symbol}: ${error.message}`); }
    }
  }
  if (problems.length) throw new Error(`Incomplete ${kind} data through ${target}:\n${problems.join('\n')}`);
  if (historicalCoverage.size) {
    const gaps = [...historicalCoverage].sort(([left], [right]) => left.localeCompare(right))
      .map(([date, count]) => `${date} (${count} companies)`).join(', ');
    const summary = `Historical sessions without dated Yahoo valuations: ${gaps}`;
    console.warn(summary);
    if (process.env.GITHUB_STEP_SUMMARY) await appendFile(process.env.GITHUB_STEP_SUMMARY, `${summary}\n\n`);
  }
  if (pending.length) console.warn(`::warning::${kind} awaiting ${target} from providers: ${pending.join(', ')}. The next scheduled refresh retries.`);
  console.log(`[freshness] ${kind}: ${files.length - awaitingProviderCount - pending.length} valuation series current through ${target}; ${awaitingProviderCount} financial-only entries awaiting provider`);
}
if (path.resolve(process.argv[1] || '') === fileURLToPath(import.meta.url)) {
  validateFreshness(process.argv[2], process.env.REFRESH_TARGET, {
    deferLatest: process.env.DEFER_LATEST_SESSION === 'true',
  }).catch(error => { console.error(error.message); process.exitCode = 1; });
}
