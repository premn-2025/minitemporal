import assert from "node:assert/strict";
import { test } from "node:test";

import { duration, layers, shortId, timeAgo } from "./format.js";

test("layers places each step one column after its deepest dependency", () => {
  const steps = [
    { id: "a" },
    { id: "b", depends_on: ["a"] },
    { id: "c", depends_on: ["a"] },
    { id: "d", depends_on: ["b", "c"] },
    { id: "e", depends_on: ["a", "d"] },
  ];
  assert.deepEqual(layers(steps), [["a"], ["b", "c"], ["d"], ["e"]]);
});

test("formatting helpers", () => {
  assert.equal(shortId("0123456789abcdef"), "01234567");
  assert.equal(timeAgo(new Date(10_000).toISOString(), 75_000), "1m ago");
  assert.equal(duration("2026-01-01T00:00:00Z", "2026-01-01T00:00:01.500Z"), "1.5 s");
  assert.equal(duration(null), "—");
});
