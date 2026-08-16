/**
 * stream-interleave-order: the persisted log.
 *
 * The log is deliberately written grouped per stream, because that is the shape every
 * real system already has: each producer flushes its own frames, and the file ends up
 * as sections rather than as an interleave. Grouping destroys arrival order, so every
 * frame carries the ordinal the live merger stamped on it. That ordinal is the whole
 * reason a replay can reproduce the live interleave from a grouped file.
 *
 * Everything in this file that looks like paranoia is a case where a bad log would
 * otherwise produce a plausible transcript instead of an error.
 */

import { fail, label, listing } from './errors.js';
import {
  assertStreamId,
  declarePlan,
  planHasPriorities,
  streamIds,
  type MergePlan,
  type StreamDeclaration,
  type TiebreakPolicy,
} from './plan.js';

export const LOG_VERSION = 1;

/** A frame as the recorder saw it, before any ordering decision has been applied. */
export interface RecordedFrame {
  readonly stream: string;
  /** Position within its own stream. Dense from zero, assigned by the recorder. */
  readonly seq: number;
  /** Index of the barrier region this frame belongs to. Frames never cross a merge point. */
  readonly round: number;
  /**
   * Global admission ordinal, or null when the run did not record one. This is the only
   * evidence of causal arrival that survives a per stream grouping.
   */
  readonly arrival: number | null;
  readonly text: string;
}

export interface LoggedFrame {
  readonly seq: number;
  readonly round: number;
  readonly arrival: number | null;
  readonly text: string;
}

export interface StreamSection {
  readonly stream: string;
  readonly frames: readonly LoggedFrame[];
}

export interface MergeLog {
  readonly version: typeof LOG_VERSION;
  readonly plan: MergePlan;
  /**
   * Labels of the barriers between rounds. There are `mergePoints.length + 1` rounds,
   * because the run starts in round zero before any barrier has been crossed.
   */
  readonly mergePoints: readonly string[];
  /** One section per declared stream, in identifier order, frames in sequence order. */
  readonly streams: readonly StreamSection[];
}

export function roundCount(log: MergeLog): number {
  return log.mergePoints.length + 1;
}

/** Every frame in the log, still grouped per stream. Ordering is the merge step's job. */
export function logFrames(log: MergeLog): RecordedFrame[] {
  const frames: RecordedFrame[] = [];
  for (const section of log.streams) {
    for (const frame of section.frames) {
      frames.push({
        stream: section.stream,
        seq: frame.seq,
        round: frame.round,
        arrival: frame.arrival,
        text: frame.text,
      });
    }
  }
  return frames;
}

/** True when every frame carries an admission ordinal, which arrival ordering requires. */
export function logHasArrivals(log: MergeLog): boolean {
  for (const section of log.streams) {
    for (const frame of section.frames) {
      if (frame.arrival === null) return false;
    }
  }
  return true;
}

export function assertMergePointLabel(value: unknown, where: string): string {
  if (typeof value !== 'string' || value.length === 0) {
    fail(
      'MERGE_POINT_INVALID',
      `${where} is ${label(value)}, but a merge point needs a non empty string label. The ` +
        `label is how a later reader names the barrier when a transcript is diffed, and an ` +
        `unnamed barrier can only be referred to by an index that shifts whenever a barrier ` +
        `is added upstream.`,
    );
  }
  for (const character of value) {
    const point = character.codePointAt(0) ?? 0;
    if (point < 0x20 || point === 0x7f) {
      fail(
        'MERGE_POINT_INVALID',
        `${where} contains the control character U+${point.toString(16).padStart(4, '0').toUpperCase()}. ` +
          `Merge point labels are written into the log and printed in order explanations, ` +
          `so a control character there corrupts both. Use printable characters only.`,
      );
    }
  }
  return value;
}

/**
 * Assemble a log from frames the recorder admitted.
 *
 * Sorting sections by stream id and frames by sequence is what makes the serialized form
 * canonical: two runs that produced the same frames produce byte identical files, so a
 * file level diff means the run changed rather than that the writer flushed differently.
 */
export function buildLog(
  plan: MergePlan,
  frames: readonly RecordedFrame[],
  mergePoints: readonly string[],
): MergeLog {
  const byStream = new Map<string, LoggedFrame[]>();
  for (const id of streamIds(plan)) byStream.set(id, []);

  for (const frame of frames) {
    const bucket = byStream.get(frame.stream);
    if (bucket === undefined) {
      fail(
        'STREAM_UNKNOWN',
        `A frame names the stream ${label(frame.stream)}, which the plan does not declare. ` +
          `The plan declares ${listing(streamIds(plan))}. An undeclared stream has no rank ` +
          `and no section to be written into, so the merge would have to invent both.`,
      );
    }
    bucket.push({ seq: frame.seq, round: frame.round, arrival: frame.arrival, text: frame.text });
  }

  const sections: StreamSection[] = [];
  for (const id of streamIds(plan)) {
    const bucket = byStream.get(id) ?? [];
    bucket.sort((left, right) => left.seq - right.seq);
    sections.push({ stream: id, frames: bucket });
  }

  const log: MergeLog = {
    version: LOG_VERSION,
    plan,
    mergePoints: mergePoints.slice(),
    streams: sections,
  };
  validateLog(log);
  return log;
}

/**
 * Deterministic JSON. Keys are written in a fixed order by construction rather than by
 * sorting at the end, so the serialized bytes are a function of the run and nothing else.
 */
export function serializeLog(log: MergeLog): string {
  validateLog(log);
  return JSON.stringify({
    version: log.version,
    plan: {
      tiebreak: log.plan.tiebreak,
      streams: log.plan.streams.map((entry) => ({ id: entry.id, priority: entry.priority })),
    },
    mergePoints: log.mergePoints,
    streams: log.streams.map((section) => ({
      stream: section.stream,
      frames: section.frames.map((frame) => ({
        seq: frame.seq,
        round: frame.round,
        arrival: frame.arrival,
        text: frame.text,
      })),
    })),
  });
}

/** Read a log from JSON text or from an already parsed value, checking every field. */
export function parseLog(input: string | unknown): MergeLog {
  let raw: unknown = input;
  if (typeof input === 'string') {
    try {
      raw = JSON.parse(input);
    } catch (cause) {
      const detail = cause instanceof Error ? cause.message : String(cause);
      fail(
        'LOG_MALFORMED',
        `The log text is not valid JSON (${detail}). A truncated log usually means the ` +
          `writer was killed mid flush, and a partial log cannot be merged because the ` +
          `missing tail is indistinguishable from a stream that simply stopped. Re run, or ` +
          `merge the last complete log.`,
      );
    }
  }
  if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) {
    fail(
      'LOG_MALFORMED',
      `A log must be a JSON object, but this is ${label(raw)}. If you are holding an array ` +
        `of frames, build a log with a plan first so the merge knows what streams exist.`,
    );
  }
  const record = raw as Record<string, unknown>;

  if (record['version'] !== LOG_VERSION) {
    fail(
      'LOG_MALFORMED',
      `The log declares version ${label(record['version'])} but this build reads version ` +
        `${LOG_VERSION}. Merging across log versions would silently reinterpret fields, and ` +
        `an ordering field read with the wrong meaning produces a transcript that looks ` +
        `correct. Convert the log, or read it with the matching version of this module.`,
    );
  }

  const plan = parsePlanRecord(record['plan']);

  const mergePointsRaw = record['mergePoints'];
  if (!Array.isArray(mergePointsRaw)) {
    fail(
      'LOG_MALFORMED',
      `The log field "mergePoints" is ${label(mergePointsRaw)}, but it must be an array of ` +
        `labels, empty when the run had no barriers. Without it there is no way to know how ` +
        `many rounds the run had, and a frame in round two would be unplaceable.`,
    );
  }
  const mergePoints = mergePointsRaw.map((value, index) =>
    assertMergePointLabel(value, `The merge point label at position ${index}`),
  );

  const streamsRaw = record['streams'];
  if (!Array.isArray(streamsRaw)) {
    fail(
      'LOG_MALFORMED',
      `The log field "streams" is ${label(streamsRaw)}, but it must be an array of one ` +
        `section per declared stream.`,
    );
  }

  const sections: StreamSection[] = streamsRaw.map((value, index) =>
    parseSection(value, index),
  );

  const log: MergeLog = { version: LOG_VERSION, plan, mergePoints, streams: sections };
  validateLog(log);
  return log;
}

function parsePlanRecord(value: unknown): MergePlan {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    fail(
      'LOG_MALFORMED',
      `The log field "plan" is ${label(value)}, but every log embeds the plan it was ` +
        `recorded under. Without it the reader would supply its own plan, and a plan that ` +
        `disagrees with the recording is how a replay quietly renders a different order.`,
    );
  }
  const record = value as Record<string, unknown>;
  const streamsRaw = record['streams'];
  if (!Array.isArray(streamsRaw)) {
    fail(
      'LOG_MALFORMED',
      `The embedded plan has ${label(streamsRaw)} for its streams, but it must be an array ` +
        `of declarations.`,
    );
  }
  const declarations: StreamDeclaration[] = streamsRaw.map((entry, index) => {
    if (entry === null || typeof entry !== 'object' || Array.isArray(entry)) {
      fail(
        'LOG_MALFORMED',
        `The embedded plan has ${label(entry)} at stream position ${index}, but each entry ` +
          `must be an object with an id and a priority that may be null.`,
      );
    }
    const item = entry as Record<string, unknown>;
    const id = assertStreamId(item['id'], `The embedded plan stream id at position ${index}`);
    const priority = item['priority'];
    if (priority === null || priority === undefined) return { id };
    if (typeof priority !== 'number') {
      fail(
        'LOG_MALFORMED',
        `The embedded plan gives stream ${label(id)} the priority ${label(priority)}, which ` +
          `is neither a number nor null.`,
      );
    }
    return { id, priority };
  });

  const tiebreak = record['tiebreak'];
  return declarePlan({ streams: declarations, tiebreak: tiebreak as TiebreakPolicy });
}

function parseSection(value: unknown, index: number): StreamSection {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    fail(
      'LOG_MALFORMED',
      `The stream section at position ${index} is ${label(value)}, but each section must be ` +
        `an object with a stream name and a frames array.`,
    );
  }
  const record = value as Record<string, unknown>;
  const stream = assertStreamId(record['stream'], `The stream name of section ${index}`);
  const framesRaw = record['frames'];
  if (!Array.isArray(framesRaw)) {
    fail(
      'LOG_MALFORMED',
      `The section for stream ${label(stream)} has ${label(framesRaw)} for its frames, but ` +
        `it must be an array, empty when the stream produced nothing.`,
    );
  }
  const frames: LoggedFrame[] = framesRaw.map((entry, position) => {
    if (entry === null || typeof entry !== 'object' || Array.isArray(entry)) {
      fail(
        'LOG_MALFORMED',
        `Frame ${position} of stream ${label(stream)} is ${label(entry)}, but a frame must ` +
          `be an object with seq, round, arrival and text.`,
      );
    }
    const item = entry as Record<string, unknown>;
    const seq = requireOrdinal(item['seq'], `The seq of frame ${position} in stream ${label(stream)}`);
    const round = requireOrdinal(
      item['round'],
      `The round of frame ${position} in stream ${label(stream)}`,
    );
    const arrivalRaw = item['arrival'];
    const arrival =
      arrivalRaw === null || arrivalRaw === undefined
        ? null
        : requireOrdinal(arrivalRaw, `The arrival of frame ${position} in stream ${label(stream)}`);
    const text = item['text'];
    if (typeof text !== 'string') {
      fail(
        'LOG_MALFORMED',
        `Frame ${position} of stream ${label(stream)} has ${label(text)} for its text. A ` +
          `frame that is not text has no length, so it cannot be placed in a rendered ` +
          `transcript and cannot be attributed by character offset. Serialize the payload ` +
          `before recording it.`,
      );
    }
    return { seq, round, arrival, text };
  });
  return { stream, frames };
}

function requireOrdinal(value: unknown, where: string): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    fail(
      'LOG_MALFORMED',
      `${where} is ${label(value)}, but it must be a non negative safe integer. Ordinals are ` +
        `compared exactly, and a float or a value past the safe integer range compares ` +
        `differently before and after a JSON round trip, which is how a replay drifts from ` +
        `the live run.`,
    );
  }
  return value;
}

/**
 * The full consistency pass. Run on every log, whether it came off disk or was built in
 * memory, because a hand assembled log is exactly the input most likely to be subtly
 * wrong and a merge on a wrong log does not fail, it lies.
 */
export function validateLog(log: MergeLog): void {
  const declared = streamIds(log.plan);
  const rounds = roundCount(log);

  const seenLabels = new Set<string>();
  for (const point of log.mergePoints) {
    if (seenLabels.has(point)) {
      fail(
        'MERGE_POINT_INVALID',
        `The merge point ${label(point)} appears more than once. Labels are how a reader ` +
          `names a barrier when explaining why one frame sorted before another, and a ` +
          `repeated label makes that explanation ambiguous. Give each barrier a distinct name.`,
      );
    }
    seenLabels.add(point);
  }

  const present = log.streams.map((section) => section.stream);
  for (const id of present) {
    if (!declared.includes(id)) {
      fail(
        'STREAM_UNKNOWN',
        `The log carries a section for the stream ${label(id)}, which its own plan does not ` +
          `declare. The plan declares ${listing(declared)}. An undeclared stream has no rank, ` +
          `so under the priority policy its frames could not be placed at all.`,
      );
    }
  }
  for (const id of declared) {
    if (!present.includes(id)) {
      fail(
        'LOG_MALFORMED',
        `The log has no section for the declared stream ${label(id)}. Every declared stream ` +
          `gets a section, empty if it produced nothing, so that a missing section means a ` +
          `truncated file rather than a stream that stayed silent. Re read the log from a ` +
          `complete file.`,
      );
    }
  }
  if (new Set(present).size !== present.length) {
    fail(
      'LOG_MALFORMED',
      `The log carries two sections for the same stream. Sequence numbers are only unique ` +
        `within one section, so two sections for one stream means two frames can claim the ` +
        `same position in that stream. Merge the sections before reading the log.`,
    );
  }

  // Arrival evidence has to be all or nothing. A log where half the frames carry an
  // ordinal cannot be ordered by arrival without inventing positions for the other half,
  // and inventing them produces a transcript that is wrong in a way nothing reports.
  let withArrival = 0;
  let withoutArrival = 0;
  const arrivals = new Map<number, string>();
  const roundArrivalRange = new Map<number, { low: number; high: number }>();

  for (const section of log.streams) {
    let previousRound = 0;
    let previousArrival = -1;
    for (let position = 0; position < section.frames.length; position += 1) {
      const frame = section.frames[position];
      if (frame === undefined) continue;
      if (frame.seq !== position) {
        fail(
          'SEQUENCE_BROKEN',
          `Stream ${label(section.stream)} has seq ${frame.seq} at position ${position} of ` +
            `its section, but sequence numbers must be dense and start at zero. A gap means ` +
            `a frame was dropped and the transcript would be missing text with nothing to ` +
            `mark the hole. A repeat means two frames claim one position. Recover the ` +
            `missing frames or record the run again.`,
        );
      }
      if (frame.round >= rounds) {
        fail(
          'LOG_MALFORMED',
          `Frame ${frame.seq} of stream ${label(section.stream)} claims round ${frame.round}, ` +
            `but the log declares ${log.mergePoints.length} merge points, which is ` +
            `${rounds} rounds numbered 0 to ${rounds - 1}. A frame in a round the log does ` +
            `not have cannot be placed relative to any barrier.`,
        );
      }
      if (frame.round < previousRound) {
        fail(
          'LOG_MALFORMED',
          `Frame ${frame.seq} of stream ${label(section.stream)} is in round ${frame.round} ` +
            `while frame ${frame.seq - 1} is in round ${previousRound}. A stream cannot move ` +
            `back across a merge point, because a merge point is a barrier and text that ` +
            `crossed it backwards would be rendered before text it was written after.`,
        );
      }
      previousRound = frame.round;

      if (frame.arrival === null) {
        withoutArrival += 1;
      } else {
        withArrival += 1;
        const clash = arrivals.get(frame.arrival);
        if (clash !== undefined) {
          fail(
            'ARRIVAL_CORRUPT',
            `The arrival ordinal ${frame.arrival} is used by both ${clash} and by frame ` +
              `${frame.seq} of stream ${label(section.stream)}. Admission ordinals are the ` +
              `total order under the arrival policy, so a duplicate leaves two frames tied ` +
              `and puts the tiebreak back where it started. This log was written by two ` +
              `recorders, or was concatenated from two runs.`,
          );
        }
        arrivals.set(frame.arrival, `frame ${frame.seq} of stream ${label(section.stream)}`);
        if (frame.arrival <= previousArrival) {
          fail(
            'ARRIVAL_CORRUPT',
            `Frame ${frame.seq} of stream ${label(section.stream)} has arrival ` +
              `${frame.arrival}, which is not after the arrival ${previousArrival} of the ` +
              `frame before it in the same stream. Ordering by arrival would then emit part ` +
              `of this stream out of its own order, which no reader of the live run saw.`,
          );
        }
        previousArrival = frame.arrival;
        const range = roundArrivalRange.get(frame.round);
        if (range === undefined) {
          roundArrivalRange.set(frame.round, { low: frame.arrival, high: frame.arrival });
        } else {
          range.low = Math.min(range.low, frame.arrival);
          range.high = Math.max(range.high, frame.arrival);
        }
      }
    }
  }

  if (withArrival > 0 && withoutArrival > 0) {
    fail(
      'ARRIVAL_CORRUPT',
      `${withArrival} frames carry an arrival ordinal and ${withoutArrival} do not. An ` +
        `arrival ordering built from this log would be part recorded and part invented, and ` +
        `the invented half would look exactly like the recorded half. Record the run again ` +
        `with a single recorder, or render this log under the priority policy, which needs ` +
        `no arrival evidence.`,
    );
  }

  // Merge points are barriers, so the admission ordinals of a later round must all be
  // above every ordinal of an earlier one. When they are not, the log was stitched
  // together from pieces and the barrier no longer means anything.
  let ceiling = -1;
  for (let round = 0; round < rounds; round += 1) {
    const range = roundArrivalRange.get(round);
    if (range === undefined) continue;
    if (range.low <= ceiling) {
      fail(
        'ARRIVAL_CORRUPT',
        `Round ${round} contains the arrival ordinal ${range.low}, which is not above every ` +
          `ordinal of the rounds before it. A merge point is a barrier: everything admitted ` +
          `after it has a higher ordinal than everything admitted before it. An overlap ` +
          `means the rounds were recorded by different runs and the barrier no longer ` +
          `separates anything.`,
      );
    }
    ceiling = range.high;
  }

  if (log.plan.tiebreak === 'priority' && !planHasPriorities(log.plan)) {
    fail(
      'PLAN_INVALID',
      `The log was recorded under the priority policy but its embedded plan declares no ` +
        `priorities, so the order it was recorded under cannot be reproduced.`,
    );
  }
}
