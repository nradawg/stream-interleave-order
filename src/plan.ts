/**
 * stream-interleave-order: the merge plan.
 *
 * A plan names every stream that may contribute and states, once and explicitly, how
 * concurrent frames are ordered against each other. The policy lives here rather than
 * at the merge call because a transcript that was recorded under one policy and
 * rendered under another is the exact failure this module exists to prevent, and a
 * policy that travels with the log can be checked against the policy the reader asked
 * for.
 */

import { createHash } from 'node:crypto';
import { fail, label, listing } from './errors.js';

/**
 * How two frames in the same round, from different streams, are ordered.
 *
 * There is no default. Both answers are defensible and they produce different
 * transcripts, so choosing one silently would hide the decision inside a library:
 *
 * - `arrival` reproduces what a reader watching the live run saw. It needs the recorder
 *   to have stamped an admission ordinal, because arrival order is not recoverable from
 *   a log that groups frames per stream.
 * - `priority` orders by the rank the operator declared. It is computable from any log,
 *   it is stable when a stream is slow, and it does not reproduce the live interleave.
 */
export type TiebreakPolicy = 'arrival' | 'priority';

export interface StreamDeclaration {
  /** Stable identifier for the stream, for example a subagent name or a tool call id. */
  readonly id: string;
  /**
   * Lower sorts earlier under the `priority` policy. Either every stream declares one
   * or none does, so that a priority render is either fully defined or refused.
   */
  readonly priority?: number;
}

export interface PlanOptions {
  readonly streams: readonly StreamDeclaration[];
  readonly tiebreak: TiebreakPolicy;
}

export interface ResolvedStream {
  readonly id: string;
  /** Null when the plan declared no priorities at all. */
  readonly priority: number | null;
  /** Dense position in priority order, used as the ordering field so keys stay narrow. */
  readonly rank: number;
}

export interface MergePlan {
  readonly tiebreak: TiebreakPolicy;
  /** Declared streams in identifier order, which is the order a log serializes them in. */
  readonly streams: readonly ResolvedStream[];
  /** Hash over the policy and the declarations, so a replay can prove it used the same plan. */
  readonly digest: string;
}

const MAX_STREAM_ID = 128;

/** Never legal inside a stream id, so no two distinct plans can hash to the same digest. */
const UNIT_SEPARATOR = '\u001f';

/**
 * Stream ids end up in serialized logs, in order keys, and in error messages. Control
 * characters in any of those three places cause silent damage rather than a failure: a
 * newline splits a log line, a tab shifts a rendered column, and a backspace can hide
 * text from a reviewer reading a diff.
 */
export function assertStreamId(value: unknown, where: string): string {
  if (typeof value !== 'string') {
    fail(
      'PLAN_INVALID',
      `${where} must be a string, but it is ${label(value)}. Stream identifiers are ` +
        `written into the log and into order keys, so they cannot be inferred from a ` +
        `number or an object. Pass the stream name you use everywhere else.`,
    );
  }
  if (value.length === 0) {
    fail(
      'PLAN_INVALID',
      `${where} is the empty string. An empty identifier cannot be told apart from a ` +
        `missing one when the log is read back, so a frame attributed to it would have ` +
        `no owner. Give the stream a name.`,
    );
  }
  if (value.length > MAX_STREAM_ID) {
    fail(
      'PLAN_INVALID',
      `${where} is ${value.length} characters long, which is over the limit of ` +
        `${MAX_STREAM_ID}. Identifiers this long are usually a payload that leaked into ` +
        `the name field. Use a short stable name and keep the payload in the frame text.`,
    );
  }
  for (const character of value) {
    const point = character.codePointAt(0) ?? 0;
    if (point < 0x20 || point === 0x7f) {
      fail(
        'PLAN_INVALID',
        `${where} contains the control character U+${point.toString(16).padStart(4, '0').toUpperCase()}. ` +
          `Control characters survive serialization and then corrupt whatever reads the ` +
          `log: a newline splits a record, a backspace hides text in a review. Remove it ` +
          `from the stream name.`,
      );
    }
  }
  if (value.trim() !== value) {
    fail(
      'PLAN_INVALID',
      `${where} is ${label(value)}, which has leading or trailing whitespace. Two streams ` +
        `whose names differ only in padding look identical in every rendered transcript ` +
        `while sorting as different streams. Trim the name.`,
    );
  }
  return value;
}

/** Build and validate a plan. Every rejection here is a case where a merge would have guessed. */
export function declarePlan(options: PlanOptions): MergePlan {
  if (options === null || typeof options !== 'object') {
    fail('PLAN_INVALID', `A plan must be an options object, but it is ${label(options)}.`);
  }
  const { streams, tiebreak } = options;
  if (tiebreak !== 'arrival' && tiebreak !== 'priority') {
    fail(
      'PLAN_INVALID',
      `The plan sets tiebreak to ${label(tiebreak)}, which is not a policy this module ` +
        `implements. There is deliberately no default: "arrival" reproduces the live ` +
        `interleave and needs recorded admission ordinals, "priority" orders by declared ` +
        `rank and is computable from any log. Pick one explicitly.`,
    );
  }
  if (!Array.isArray(streams) || streams.length === 0) {
    fail(
      'PLAN_INVALID',
      `The plan declares ${label(streams)} for its streams, but it needs a non empty ` +
        `array of declarations. A merge cannot place a frame from a stream the plan has ` +
        `never heard of, so the full set has to be stated up front.`,
    );
  }

  const seen = new Set<string>();
  const withPriority: string[] = [];
  const withoutPriority: string[] = [];
  const priorities = new Map<number, string>();
  const declared: { id: string; priority: number | null }[] = [];

  for (let index = 0; index < streams.length; index += 1) {
    const entry = streams[index];
    if (entry === null || typeof entry !== 'object') {
      fail(
        'PLAN_INVALID',
        `Stream declaration at position ${index} is ${label(entry)}, but each declaration ` +
          `must be an object with an id. Wrap bare names as { id: name }.`,
      );
    }
    const id = assertStreamId(entry.id, `The stream id at position ${index}`);
    if (seen.has(id)) {
      fail(
        'PLAN_INVALID',
        `The plan declares the stream ${label(id)} more than once. Two declarations for ` +
          `one name means two possible priorities for the same frames, and the merge would ` +
          `have to pick one. Declare each stream exactly once.`,
      );
    }
    seen.add(id);

    const priority = entry.priority;
    if (priority === undefined) {
      withoutPriority.push(id);
      declared.push({ id, priority: null });
      continue;
    }
    if (typeof priority !== 'number' || !Number.isSafeInteger(priority)) {
      fail(
        'PLAN_INVALID',
        `The stream ${label(id)} declares the priority ${label(priority)}, which is not a ` +
          `safe integer. Priorities are compared exactly and serialized into the log, so a ` +
          `float or a value past the safe integer range would compare one way in memory ` +
          `and another after a round trip. Use a plain integer.`,
      );
    }
    const clash = priorities.get(priority);
    if (clash !== undefined) {
      fail(
        'PLAN_INVALID',
        `The streams ${label(clash)} and ${label(id)} both declare priority ${priority}. ` +
          `Under the priority policy that tie would fall through to whatever order the ` +
          `declarations happened to be written in, which is exactly the accidental ` +
          `tiebreak this module refuses to have. Give them distinct priorities.`,
      );
    }
    priorities.set(priority, id);
    withPriority.push(id);
    declared.push({ id, priority });
  }

  if (withPriority.length > 0 && withoutPriority.length > 0) {
    fail(
      'PLAN_INVALID',
      `The plan declares priorities for ${listing(withPriority)} but not for ` +
        `${listing(withoutPriority)}. A partially ranked plan has no total order: the ` +
        `unranked streams would need an invented rank. Either declare a priority on every ` +
        `stream or on none of them.`,
    );
  }

  if (tiebreak === 'priority' && withPriority.length === 0) {
    fail(
      'PLAN_INVALID',
      `The plan asks for the priority policy but no stream declares a priority, so there ` +
        `is nothing to order concurrent frames by. Add a distinct integer priority to each ` +
        `stream, or use the arrival policy and record admission ordinals instead.`,
    );
  }

  const ranked = declared.slice();
  if (withPriority.length > 0) {
    ranked.sort((left, right) => (left.priority ?? 0) - (right.priority ?? 0));
  } else {
    ranked.sort((left, right) => (left.id < right.id ? -1 : left.id > right.id ? 1 : 0));
  }
  const rankById = new Map<string, number>();
  ranked.forEach((entry, index) => rankById.set(entry.id, index));

  const resolved: ResolvedStream[] = declared
    .slice()
    .sort((left, right) => (left.id < right.id ? -1 : left.id > right.id ? 1 : 0))
    .map((entry) => ({ id: entry.id, priority: entry.priority, rank: rankById.get(entry.id) ?? 0 }));

  const digest = canonicalDigest([
    'plan/1',
    tiebreak,
    ...resolved.map((entry) => `${entry.id}${entry.priority === null ? '-' : entry.priority}`),
  ]);

  return { tiebreak, streams: resolved, digest };
}

export function planStream(plan: MergePlan, id: string): ResolvedStream | undefined {
  return plan.streams.find((entry) => entry.id === id);
}

export function planHasPriorities(plan: MergePlan): boolean {
  return plan.streams.every((entry) => entry.priority !== null);
}

export function streamIds(plan: MergePlan): string[] {
  return plan.streams.map((entry) => entry.id);
}

/**
 * Hash a list of already canonical parts.
 *
 * The unit separator between parts matters: joining with a character that can appear
 * inside a part lets two different plans hash the same, which would let a replay claim
 * it used the recorded plan when it did not.
 */
export function canonicalDigest(parts: readonly string[]): string {
  const hash = createHash('sha256');
  for (const part of parts) {
    hash.update(part, 'utf8');
    hash.update(UNIT_SEPARATOR, 'utf8');
  }
  return hash.digest('hex').slice(0, 32);
}
