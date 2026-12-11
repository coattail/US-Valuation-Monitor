import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { buildSnapshotIndexRow } from "../packages/data-pipeline/src/split-company-dataset.ts";
import { validateCompanySnapshotAgreement, validateCompanySeriesPayloads } from "./validate-company-series.mjs";
import { validateFreshness } from "./validate-data-freshness.mjs";

test("current company coverage distinguishes missing historical quotes from lost verified rows", async t => {
  const dataDir = await mkdtemp(join(tmpdir(), "company-freshness-"));
  t.after(() => rm(dataDir, { recursive: true, force: true }));
  const seriesDir = join(dataDir, "company-series");
  await mkdir(seriesDir);
  const dates = ["2026-12-04", "2026-12-10"];
  await Promise.all(Array.from({length: 100}, (_, index) => writeFile(join(seriesDir, `${index}.json`),
    JSON.stringify({ symbol: `STOCK${index}`, points: dates.map(date => ({ date })) }))));
  const index = join(dataDir, "company-yahoo-daily-metrics.json");
  await writeFile(index, JSON.stringify({ symbols: {} }));
  await validateFreshness("company", "2026-12-10", { dataDir });
  await assert.rejects(validateFreshness("company", "2026-12-11", { dataDir }), /STOCK0: 2026-12-11/);
  await writeFile(index, JSON.stringify({ symbols: { STOCK0: [{
    date: "2026-12-08", pe_ttm: 38.5, source: "yahoo-quote-api-latest", metricSessionDates: { pe_ttm: "2026-12-08" },
  }] } }));
  await assert.rejects(validateFreshness("company", "2026-12-10", { dataDir }), /STOCK0: 2026-12-08/);
});

test("company validation accepts a recent published Yahoo TTM anchor", () => {
  const summary = validateCompanySeriesPayloads(
    [
      {
        symbol: "TSM",
        points: [
          { date: "2026-07-08", pe_ttm: 37.978074 },
          { date: "2026-07-09", pe_ttm: 38.35 },
        ],
      },
    ],
    {
      TSM: [{ date: "2026-07-08", pe_ttm: 37.978074 }],
    }
  );

  assert.equal(summary.companyCount, 1);
  assert.equal(summary.recentYahooAnchorCount, 1);
});

test("company validation rejects stale published PE when Yahoo arrives late", () => {
  assert.throws(
    () =>
      validateCompanySeriesPayloads(
        [
          {
            symbol: "TSM",
            points: [
              { date: "2026-07-08", pe_ttm: 44.70578 },
              { date: "2026-07-09", pe_ttm: 47.965694 },
            ],
          },
        ],
        {
          TSM: [{ date: "2026-07-08", pe_ttm: 37.978074 }],
        }
      ),
    /TSM Yahoo TTM PE mismatch on 2026-07-08/
  );
});

test("company validation rejects a published Forward PE that differs from Yahoo", () => {
  assert.throws(
    () =>
      validateCompanySeriesPayloads(
        [
          {
            symbol: "META",
            points: [
              { date: "2026-07-16", pe_ttm: 24.17, pe_forward: 21.64 },
              { date: "2026-07-17", pe_ttm: 23.49, pe_forward: 21.64 },
            ],
          },
        ],
        {
          META: [{ date: "2026-07-17", pe_ttm: 23.49, pe_forward: 18.31 }],
        }
      ),
    /META Yahoo Forward PE mismatch on 2026-07-17/
  );
});

test("company validation waits for the price series to reach a future Yahoo metric date", () => {
  const summary = validateCompanySeriesPayloads(
    [
      {
        symbol: "TCEHY",
        points: [
          { date: "2026-07-16", pe_ttm: 17.245553, pe_forward: 12.92 },
          { date: "2026-07-17", pe_ttm: 17.1499, pe_forward: 12.92 },
          { date: "2026-07-21", pe_ttm: 17.4, pe_forward: 13.1 },
        ],
      },
    ],
    {
      TCEHY: [{ date: "2026-07-20", pe_ttm: 17.248368, pe_forward: null }],
    }
  );

  assert.equal(summary.companyCount, 1);
  assert.equal(summary.recentYahooAnchorCount, 0);
});

test("company validation applies the Yahoo rule to every symbol", () => {
  assert.throws(
    () =>
      validateCompanySeriesPayloads(
        [
          {
            symbol: "ABC",
            points: [
              { date: "2026-07-08", pe_ttm: 30 },
              { date: "2026-07-09", pe_ttm: 30.2 },
            ],
          },
        ],
        {
          ABC: [{ date: "2026-07-08", pe_ttm: 20 }],
        }
      ),
    /ABC Yahoo TTM PE mismatch/
  );
});

test("company validation protects the long TSM forward PE history", () => {
  const summary = validateCompanySeriesPayloads(
    [
      {
        symbol: "TSM",
        points: [
          { date: "2015-12-31", pe_forward: 13.97, pe_ttm: 20 },
          ...Array.from({ length: 500 }, (_, index) => ({
            date: `2016-01-${String((index % 28) + 1).padStart(2, "0")}`,
            pe_forward: 14 + index / 100,
            pe_ttm: 20,
          })),
          { date: "2026-07-17", pe_forward: 27.03, pe_ttm: 30 },
        ],
      },
    ],
    {},
    { requireTsmForwardHistory: true }
  );

  assert.equal(summary.companyCount, 1);
});

test("company validation rejects an extreme short-window TSM forward PE jump", () => {
  assert.throws(
    () =>
      validateCompanySeriesPayloads(
        [
          {
            symbol: "TSM",
            points: [
              { date: "2015-12-31", pe_forward: 20, pe_ttm: 20 },
              ...Array.from({ length: 500 }, (_, index) => ({
                date: "2016-01-01",
                pe_forward: index === 0 ? 200 : 20 + index / 100,
                pe_ttm: 20,
              })),
              { date: "2026-07-17", pe_forward: 27.03, pe_ttm: 30 },
            ],
          },
        ],
        {},
        { requireTsmForwardHistory: true }
      ),
    /TSM forward PE validation failed:/
  );
});

test('company validation checks PB and requires exact Current table equality', () => {
  assert.throws(() => validateCompanySeriesPayloads([{ symbol: 'GOOG', points: [{ date: '2026-10-29', pe_ttm: 16.96, pb: 6.02 }] }], { GOOG: [{ date: '2026-10-29', pe_ttm: 16.97, source: 'yahoo-key-statistics-valuation-measures:current-table' }] }), /TTM PE mismatch/);
  assert.throws(() => validateCompanySeriesPayloads([{ symbol: 'XYZ', points: [{ date: '2026-10-29', pb: 8 }] }], { XYZ: [{ date: '2026-10-29', pb: 6.02 }] }), /PB mismatch/);
});


test('publication validation rejects wrong symbols, dates, duplicates and snapshot/series divergence', () => {
  const payload = { indexId: 'company_goog', symbol: 'GOOG', points: [{ date: '2026-10-29', pe_ttm: 17 }] };
  const row = { id: 'company_goog', symbol: 'GOOG', date: '2026-10-29', pe_ttm: 17 };
  assert.doesNotThrow(() => validateCompanySnapshotAgreement([payload], { indices: [row] }));
  for (const changed of [{ ...row, symbol: 'GOOGL' }, { ...row, date: '2026-10-28' }, { ...row, pe_ttm: 14.74 }]) {
    assert.throws(() => validateCompanySnapshotAgreement([payload], { indices: [changed] }), /mismatch/);
  }
});

test('an unavailable Current value cannot be filled with a historical or quote fallback', () => {
  assert.throws(() => validateCompanySeriesPayloads([{ symbol: 'CRWD', points: [{ date: '2026-10-29', pe_ttm: 100 }] }], { CRWD: [{ date: '2026-10-29', pe_ttm: null, metricSources: { pe_ttm: 'yahoo-key-statistics-valuation-measures:current-table' } }] }), /unavailable Current/);
});

test("company snapshot exposes previous observations with their own dates while the latest session stays incomplete", () => {
  const points = [
    { date: "2026-11-24", pe_ttm: 20, pb: 8 },
    { date: "2026-11-25", pe_ttm: 30, pb: null },
    { date: "2026-11-27", pe_ttm: null, pb: null, pe_forward: 19 },
  ];
  const company = { id: "company_demo", symbol: "DEMO", displayName: "Demo", points };
  const row = buildSnapshotIndexRow(company);
  assert.equal(row.date, "2026-11-27");
  assert.equal(row.pe_ttm, null);
  assert.equal(row.pb, null);
  assert.equal(row.pe_forward, 19);
  assert.deepEqual(row.latestAvailable, {
    pe_ttm: { date: "2026-11-25", value: 30, percentile_10y: 0.75, pe_ttm_change_1y: 0.5 },
    pb: { date: "2026-11-24", value: 8 },
  });
  points[2].valuationSources = { pe_ttm: { verifiedSession: "2026-11-27" } };
  assert.equal(buildSnapshotIndexRow(company).latestAvailable.pe_ttm, undefined);
  points[2].pb = 9;
  assert.equal(buildSnapshotIndexRow(company).latestAvailable, undefined);
});
