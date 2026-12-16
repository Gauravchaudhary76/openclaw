import { expect, it } from "vitest";
import { decodePreparedTranscript, encodePreparedTranscript } from "./prepared-transcript-codec.js";

it("keeps every event in order while bounding how much one block decodes", () => {
  const mebibyte = 1024 * 1024;
  const sizes = [...Array.from({ length: 40 }, () => 1), 5, 5, 5, 20, 1, 1].map((size, index) =>
    index < 40 ? size : size * mebibyte,
  );
  const events = sizes.map((size, index) => ({ id: `event-${index}`, content: "x".repeat(size) }));
  const blocks = encodePreparedTranscript(events);
  expect([...decodePreparedTranscript(blocks)]).toEqual(events);
  for (const block of blocks) {
    const decoded = [...decodePreparedTranscript([block])];
    expect(decoded.length === 1 || block.byteLength <= 8 * mebibyte).toBe(true);
  }
  expect(blocks.length).toBeLessThan(events.length / 2);
  expect(encodePreparedTranscript([])).toEqual([]);
});
