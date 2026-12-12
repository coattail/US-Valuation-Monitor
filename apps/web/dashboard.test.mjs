import test from "node:test";
import assert from "node:assert/strict";
import { distribution, trendSeries, numericSort } from "./dashboard.js";

test("distribution recomputes from ten-year ranks and counts unavailable values separately", () => {
  const rows = [
    [19, .2], [38, .8], [24, .79], [null, .99], [0, .1], [-4, 0], [2, null],
  ].map(([pe_ttm, percentile_10y]) => ({ pe_ttm, percentile_10y, regime: "low" }));
  assert.deepEqual(distribution(rows), { low: 1, neutral: 1, high: 1, unavailable: 4 });
  assert.deepEqual(distribution([]), { low: 0, neutral: 0, high: 0, unavailable: 0 });
});

test("trend uses the latest session, keeps the inclusive date boundary and breaks at missing data", () => {
  const points = [
    ["2024-01-02", 10], ["2024-01-03", 11], ["2024-01-04", null], ["2024-01-05", 12],
    ["2025-01-02", -7], ["2025-01-03", null],
  ].map(([date, pe_ttm]) => ({date, pe_ttm}));
  const trend = trendSeries(points, 1);
  assert.equal(trend[0][0], Date.parse("2024-01-03"));
  assert.deepEqual(trend.map(p => p[1]), [11, null, 12, null, -7, null]);
  assert.equal(trendSeries(points, 3)[0][1], 10);
  assert.deepEqual(trendSeries([], 1), []);
});

test("missing multiples always sort last without losing zero or negative values", () => {
  const rows = [null, -2, 0, 10, NaN];
  assert.deepEqual([...rows].sort((a, b) => numericSort(a, b, true)), [-2, 0, 10, null, NaN]);
  assert.deepEqual([...rows].sort(numericSort), [10, 0, -2, null, NaN]);
});
