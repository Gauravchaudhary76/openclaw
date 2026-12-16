import { deserialize, serialize } from "node:v8";
import type { TranscriptEvent } from "./session-accessor.types.js";

const BLOCK_EVENTS = 32;
const BLOCK_BYTES = 8 * 1024 * 1024;

function encodeBlock(events: readonly TranscriptEvent[]): Uint8Array[] {
  const bytes = serialize(events);
  if (events.length === 1 || bytes.byteLength <= BLOCK_BYTES) {
    return [bytes];
  }
  const middle = Math.ceil(events.length / 2);
  return [...encodeBlock(events.slice(0, middle)), ...encodeBlock(events.slice(middle))];
}

export function encodePreparedTranscript(events: readonly TranscriptEvent[]): Uint8Array[] {
  const blocks: Uint8Array[] = [];
  for (let start = 0; start < events.length; start += BLOCK_EVENTS) {
    blocks.push(...encodeBlock(events.slice(start, start + BLOCK_EVENTS)));
  }
  return blocks;
}

export function* decodePreparedTranscript(
  blocks: Iterable<Uint8Array>,
): Generator<TranscriptEvent, void, unknown> {
  for (const block of blocks) {
    const events: TranscriptEvent[] = deserialize(block);
    for (const event of events) {
      yield event;
    }
  }
}
