/**
 * stream-interleave-order: the merge.
 *
 * The whole module reduces to one rule: the total order is a function of fields that
 * exist in the log, and of nothing else. Not of the order the frames were handed to the
 * sort, not of the order the sections appear in the file, not of a clock read at merge
 * time. Every frame gets an order key built only from persisted fields, keys are unique,
 * and the sort compares keys. That is what makes the live path and the replay path agree.
 */

import { fail, label } from './errors.js';
import {
  canonicalDigest,
  planHasPriorities,
  planStream,
  type MergePlan,
  type TiebreakPolicy,
} from './plan.js';
import {
  logFrames,
  logHasArrivals,
  parseLog,
  roundCount,
  validateLog,
  type MergeLog,
  type RecordedFrame,
} from './log.js';

export interface MergeOptions {
  /**
   * Render under a policy other than the one the log was recorded under. Explicit only:
   * a mismatch is never resolved silently, because a transcript rendered under the wrong
   * policy is well formed, plausible, and wrong.
   */
  readonly tiebreak?: TiebreakPolicy;
}

export interface PlacedFrame extends RecordedFrame {
  /** Position in the total order. */
  readonly index: number;
  /** The value the sort actually compared. Unique across the transcript by construction. */
  readonly orderKey: string;
  /** Character offset of this frame's text in the rendered transcript. */
  readonly start: number;
  /** Character offset one past the end of this frame's text. */
  readonly end: number;
}

export interface Transcript {
  readonly tiebreak: TiebreakPolicy;
  readonly planDigest: string;
  readonly mergePoints: readonly string[];
  readonly frames: readonly PlacedFrame[];
  readonly text: string;
  /**
   * Hash of the interleave alone. Two runs whose content differs but whose order matches
   * share this digest, so an eval diff can say "the merge changed" instead of "something
   * changed".
   */
  readonly orderDigest: string;
  /** Hash of the rendered text alone, for the other half of that question. */
  readonly textDigest: string;
}

/**
 * Fixed width decimal fields make lexicographic comparison agree with numeric
 * comparison, which is what lets an order key be a single string. The width is checked
 * rather than assumed: a run past the width would wrap around into a smaller key and
 * reorder the transcript without failing.
 */
const FIELD_WIDTH = 12;
const FIELD_LIMIT = 10 ** FIELD_WIDTH;

function field(value: number, what: string): string {
  if (value >= FIELD_LIMIT) {
    fail(
      'ORDER_UNDEFINED',
      `The ${what} is ${value}, which does not fit the ${FIELD_WIDTH} digit field an order ` +
        `key uses. A wider value would compare as a smaller key and silently reorder the ` +
        `transcript. Split the run into segments before it reaches ${FIELD_LIMIT} of them.`,
    );
  }
  return String(value).padStart(FIELD_WIDTH, '0');
}

/**
 * Build the key a frame sorts on.
 *
 * The leading letter keeps keys from two policies from ever comparing against each
 * other, so a transcript accidentally assembled from a mix of both fails a uniqueness
 * check rather than producing a half sorted result.
 */
export function orderKeyFor(
  plan: MergePlan,
  frame: RecordedFrame,
  tiebreak: TiebreakPolicy,
): string {
  const round = field(frame.round, 'round index');
  if (tiebreak === 'arrival') {
    if (frame.arrival === null) {
      fail(
        'ARRIVAL_MISSING',
        `Frame ${frame.seq} of stream ${label(frame.stream)} has no arrival ordinal, so it ` +
          `cannot be placed under the arrival policy. Arrival order is not recoverable from ` +
          `a log grouped per stream: the grouping is the thing that destroyed it. Re record ` +
          `the run with this module's recorder, or render under the priority policy.`,
      );
    }
    return `A${round}.${field(frame.arrival, 'arrival ordinal')}`;
  }
  const resolved = planStream(plan, frame.stream);
  if (resolved === undefined) {
    fail(
      'STREAM_UNKNOWN',
      `Frame ${frame.seq} names the stream ${label(frame.stream)}, which the plan does not ` +
        `declare, so it has no rank to sort by.`,
    );
  }
  return `P${round}.${field(resolved.rank, 'stream rank')}.${field(frame.seq, 'sequence number')}`;
}

/** Merge a log into one transcript. Deterministic given the log and the policy. */
export function mergeTranscript(log: MergeLog, options: MergeOptions = {}): Transcript {
  validateLog(log);
  const tiebreak = options.tiebreak ?? log.plan.tiebreak;
  if (tiebreak !== 'arrival' && tiebreak !== 'priority') {
    fail(
      'ORDER_UNDEFINED',
      `The merge was asked for the tiebreak ${label(tiebreak)}, which is not a policy this ` +
        `module implements. Use "arrival" or "priority".`,
    );
  }

  if (tiebreak === 'arrival' && !logHasArrivals(log)) {
    fail(
      'ARRIVAL_MISSING',
      `The arrival policy was requested but this log records no admission ordinals, so the ` +
        `live interleave is not in the file. Sorting the sections as they are stored would ` +
        `emit each stream in full, one after another, which is a transcript nobody ever ` +
        `saw. Record the run with this module's recorder, or render under the priority ` +
        `policy, which is computable from what this log does carry.`,
    );
  }
  if (tiebreak === 'priority' && !planHasPriorities(log.plan)) {
    fail(
      'ORDER_UNDEFINED',
      `The priority policy was requested but the plan embedded in this log declares no ` +
        `priorities, so concurrent frames have no declared rank to sort by. Add priorities ` +
        `to the plan and record again, or render under the arrival policy if the log carries ` +
        `admission ordinals.`,
    );
  }

  const frames = logFrames(log);
  const keyed = frames.map((frame) => ({
    frame,
    orderKey: orderKeyFor(log.plan, frame, tiebreak),
  }));

  // Keys are unique because validateLog already rejected duplicate arrival ordinals and
  // non dense sequence numbers, and because declarePlan hands out distinct ranks. This
  // assertion exists because the sort below would otherwise fall back on input order,
  // and input order is the one thing that differs between a live run and a replay. If it
  // ever fires, the validation above has a hole rather than the caller having a bad log.
  if (new Set(keyed.map((entry) => entry.orderKey)).size !== keyed.length) {
    fail(
      'ORDER_UNDEFINED',
      `Two frames produced the same order key, which leaves the merge to break a tie by ` +
        `the order it happened to receive them in. That order differs between a live run ` +
        `and a replay, so the merge stops here rather than emitting a transcript that will ` +
        `not reproduce.`,
    );
  }

  keyed.sort((left, right) =>
    left.orderKey < right.orderKey ? -1 : left.orderKey > right.orderKey ? 1 : 0,
  );

  // Post condition, not input validation: validateLog has already made this impossible,
  // by rejecting arrival ordinals that regress within a stream and by requiring dense
  // sequence numbers. It is checked anyway because it is the one kind of wrongness a
  // reader of the output would never notice, since one agent's text simply reads as if
  // it had planned backwards.
  const lastSeqSeen = new Map<string, number>();
  for (const entry of keyed) {
    const previous = lastSeqSeen.get(entry.frame.stream);
    if (previous !== undefined && entry.frame.seq <= previous) {
      fail(
        'SEQUENCE_BROKEN',
        `The merged order places frame ${entry.frame.seq} of stream ` +
          `${label(entry.frame.stream)} after frame ${previous} of the same stream. A stream ` +
          `must read in its own order no matter how it interleaves with the others, so this ` +
          `log's ordering fields contradict its sequence numbers.`,
      );
    }
    lastSeqSeen.set(entry.frame.stream, entry.frame.seq);
  }

  const placed: PlacedFrame[] = [];
  const parts: string[] = [];
  let offset = 0;
  keyed.forEach((entry, index) => {
    const start = offset;
    const end = start + entry.frame.text.length;
    placed.push({ ...entry.frame, index, orderKey: entry.orderKey, start, end });
    parts.push(entry.frame.text);
    offset = end;
  });

  const text = parts.join('');
  const orderDigest = canonicalDigest([
    'order/1',
    tiebreak,
    log.plan.digest,
    String(roundCount(log)),
    ...placed.map((frame) => `${frame.orderKey}${frame.stream}${frame.seq}`),
  ]);
  const textDigest = canonicalDigest(['text/1', text]);

  return {
    tiebreak,
    planDigest: log.plan.digest,
    mergePoints: log.mergePoints.slice(),
    frames: placed,
    text,
    orderDigest,
    textDigest,
  };
}

/**
 * Parse a serialized log and merge it.
 *
 * This is the path a replay takes, and it is deliberately the only supported one: going
 * through the parser means a replay validates the same fields a fresh read would, rather
 * than trusting an object that happens to be in memory.
 */
export function replayTranscript(
  serialized: string | unknown,
  options: MergeOptions = {},
): Transcript {
  return mergeTranscript(parseLog(serialized), options);
}

export interface PrefixReport {
  /** Number of leading frames the two transcripts agree on, in order and in content. */
  readonly frames: number;
  /** Number of leading characters the two rendered transcripts share. */
  readonly chars: number;
  readonly diverged: boolean;
}

/**
 * How much of two transcripts is a shared prefix.
 *
 * This is the number a prompt cache actually cares about. A reordered interleave usually
 * has identical content and an identical length, so a comparison of totals reports no
 * change while the cache prefix has collapsed to the first frame that moved.
 */
export function stablePrefix(left: Transcript, right: Transcript): PrefixReport {
  const limit = Math.min(left.frames.length, right.frames.length);
  let frames = 0;
  let chars = 0;
  while (frames < limit) {
    const a = left.frames[frames];
    const b = right.frames[frames];
    if (a === undefined || b === undefined) break;
    if (a.stream !== b.stream || a.seq !== b.seq || a.text !== b.text) break;
    chars += a.text.length;
    frames += 1;
  }
  if (frames < limit) {
    const a = left.frames[frames];
    const b = right.frames[frames];
    if (a !== undefined && b !== undefined) {
      const shared = commonPrefixLength(a.text, b.text);
      chars += shared;
    }
  }
  const diverged =
    frames < limit || left.frames.length !== right.frames.length || left.text !== right.text;
  return { frames, chars, diverged };
}

function commonPrefixLength(left: string, right: string): number {
  const limit = Math.min(left.length, right.length);
  let index = 0;
  while (index < limit && left[index] === right[index]) index += 1;
  return index;
}

export interface OrderDiff {
  /** Index of the first position where the two transcripts disagree. */
  readonly index: number;
  readonly left: PlacedFrame | null;
  readonly right: PlacedFrame | null;
  readonly note: string;
}

/**
 * First position where two transcripts order frames differently, or null when they agree.
 *
 * Reported as a position rather than as a text diff because a reordered transcript often
 * has the same characters in a different arrangement, and a character diff of that is
 * unreadable while the frame index points straight at the frame that moved.
 */
export function diffOrder(left: Transcript, right: Transcript): OrderDiff | null {
  const limit = Math.max(left.frames.length, right.frames.length);
  for (let index = 0; index < limit; index += 1) {
    const a = left.frames[index] ?? null;
    const b = right.frames[index] ?? null;
    if (a === null || b === null) {
      return {
        index,
        left: a,
        right: b,
        note:
          `One transcript ends at ${Math.min(left.frames.length, right.frames.length)} frames ` +
          `while the other has ${limit}. A shorter transcript is a dropped frame, not a ` +
          `reordering.`,
      };
    }
    if (a.stream !== b.stream || a.seq !== b.seq) {
      return {
        index,
        left: a,
        right: b,
        note:
          `Position ${index} holds frame ${a.seq} of stream ${label(a.stream)} on the left ` +
          `and frame ${b.seq} of stream ${label(b.stream)} on the right.`,
      };
    }
    if (a.text !== b.text) {
      return {
        index,
        left: a,
        right: b,
        note:
          `Position ${index} holds the same frame on both sides but with different text, so ` +
          `the content changed rather than the order.`,
      };
    }
  }
  return null;
}

export type OrderReason = 'merge-point' | 'priority' | 'arrival' | 'sequence';

export interface OrderExplanation {
  readonly earlier: PlacedFrame;
  readonly later: PlacedFrame;
  readonly reason: OrderReason;
  readonly detail: string;
}

/**
 * Why one frame sorts before another.
 *
 * The contested decision in this module is what orders two concurrent frames, so it is
 * worth being able to ask. The answer names the field that actually decided, which is
 * also how you find out that a transcript you assumed was arrival ordered is not.
 */
export function explainOrder(
  transcript: Transcript,
  leftIndex: number,
  rightIndex: number,
): OrderExplanation {
  const a = frameAt(transcript, leftIndex);
  const b = frameAt(transcript, rightIndex);
  if (a.index === b.index) {
    fail(
      'OUT_OF_RANGE',
      `An explanation was requested for position ${leftIndex} against itself. A frame does ` +
        `not sort before itself, so pass two different positions.`,
    );
  }
  const earlier = a.index < b.index ? a : b;
  const later = a.index < b.index ? b : a;

  if (earlier.round !== later.round) {
    const crossed = transcript.mergePoints.slice(earlier.round, later.round);
    return {
      earlier,
      later,
      reason: 'merge-point',
      detail:
        `The frames are separated by ${crossed.length} merge point` +
        `${crossed.length === 1 ? '' : 's'} (${crossed.map((name) => label(name)).join(', ')}), ` +
        `which is a barrier no frame crosses under either policy.`,
    };
  }
  if (earlier.stream === later.stream) {
    return {
      earlier,
      later,
      reason: 'sequence',
      detail:
        `Both frames come from stream ${label(earlier.stream)}, so sequence ${earlier.seq} ` +
        `precedes sequence ${later.seq} regardless of policy.`,
    };
  }
  if (transcript.tiebreak === 'arrival') {
    return {
      earlier,
      later,
      reason: 'arrival',
      detail:
        `The streams are concurrent in round ${earlier.round} and the policy is arrival, so ` +
        `admission ordinal ${String(earlier.arrival)} precedes ${String(later.arrival)}.`,
    };
  }
  return {
    earlier,
    later,
    reason: 'priority',
    detail:
      `The streams are concurrent in round ${earlier.round} and the policy is priority, so ` +
      `stream ${label(earlier.stream)} outranks stream ${label(later.stream)} no matter which ` +
      `arrived first.`,
  };
}

function frameAt(transcript: Transcript, index: number): PlacedFrame {
  const frame = transcript.frames[index];
  if (frame === undefined) {
    fail(
      'OUT_OF_RANGE',
      `Position ${label(index)} is not in this transcript, which holds ` +
        `${transcript.frames.length} frames numbered 0 to ${transcript.frames.length - 1}.`,
    );
  }
  return frame;
}

/**
 * Which stream produced the character at an offset.
 *
 * Rendering a transcript with per agent styling means answering this for every span, and
 * getting it wrong by one frame is precisely the failure where a sentence is attributed
 * to the wrong agent. Zero length frames are skipped because they own no character, and
 * returning one of them would attribute a character to a frame that did not write it.
 */
export function attribute(transcript: Transcript, offset: number): PlacedFrame {
  if (!Number.isSafeInteger(offset) || offset < 0 || offset >= transcript.text.length) {
    fail(
      'OUT_OF_RANGE',
      `The offset ${label(offset)} is outside this transcript, which is ` +
        `${transcript.text.length} characters long. Attribution answers who wrote a ` +
        `character, and there is no character at that position to answer for.`,
    );
  }
  let low = 0;
  let high = transcript.frames.length - 1;
  while (low <= high) {
    const middle = (low + high) >> 1;
    const frame = transcript.frames[middle];
    if (frame === undefined) break;
    if (offset < frame.start) {
      high = middle - 1;
    } else if (offset >= frame.end) {
      low = middle + 1;
    } else {
      return frame;
    }
  }
  fail(
    'OUT_OF_RANGE',
    `No frame covers offset ${offset}, which cannot happen for a transcript this module ` +
      `built. The frames array was modified after the merge, so the offsets no longer ` +
      `describe the rendered text.`,
  );
}

export interface AttributionRun {
  readonly stream: string;
  readonly start: number;
  readonly end: number;
  readonly frames: number;
}

/**
 * Contiguous spans of the rendered text, each owned by one stream.
 *
 * A renderer wants runs, not frames: adjacent frames from one stream are one visual
 * block, and splitting them would put a speaker label in the middle of a sentence.
 */
export function attributionRuns(transcript: Transcript): AttributionRun[] {
  const runs: AttributionRun[] = [];
  for (const frame of transcript.frames) {
    if (frame.start === frame.end) continue;
    const last = runs[runs.length - 1];
    if (last !== undefined && last.stream === frame.stream && last.end === frame.start) {
      runs[runs.length - 1] = {
        stream: last.stream,
        start: last.start,
        end: frame.end,
        frames: last.frames + 1,
      };
      continue;
    }
    runs.push({ stream: frame.stream, start: frame.start, end: frame.end, frames: 1 });
  }
  return runs;
}

/**
 * Where the two policies disagree about this log, or null when they agree.
 *
 * The choice between causal arrival and declared priority is the contested one, so make
 * it inspectable rather than a note in a document. On a log with no concurrency the
 * policies agree and this returns null, which is also the honest answer to "does it
 * matter here".
 */
export function comparePolicies(log: MergeLog): OrderDiff | null {
  validateLog(log);
  if (!logHasArrivals(log)) {
    fail(
      'ARRIVAL_MISSING',
      `The two policies cannot be compared on this log because it records no admission ` +
        `ordinals, so only the priority render exists. Record the run with this module's ` +
        `recorder to get both.`,
    );
  }
  if (!planHasPriorities(log.plan)) {
    fail(
      'ORDER_UNDEFINED',
      `The two policies cannot be compared on this log because its plan declares no ` +
        `priorities, so only the arrival render exists. Declare a distinct priority on each ` +
        `stream to get both.`,
    );
  }
  return diffOrder(
    mergeTranscript(log, { tiebreak: 'arrival' }),
    mergeTranscript(log, { tiebreak: 'priority' }),
  );
}
