/**
 * stream-interleave-order: adapters for real provider stream events.
 *
 * The recorder takes `(stream, text)`. A real run hands you provider events instead:
 * Anthropic Messages stream events, OpenAI Chat Completions chunks, OpenAI Responses
 * events, usually captured as JSONL or as raw server sent event text. These functions
 * turn those into deltas the recorder can admit, without changing how the recorder or
 * the merge work.
 *
 * Events that carry no text (starts, stops, pings, usage) yield no deltas. Shapes that
 * are not recognized also yield none, so a capture with events from a newer API
 * version still loads; `ProviderRecordReport.ignored` counts them so the caller can see.
 */

import { fail, label } from './errors.js';
import { declarePlan, type MergePlan, type TiebreakPolicy } from './plan.js';
import { createRecorder, type TranscriptRecorder } from './record.js';

export type ProviderDeltaKind = 'text' | 'tool-arguments' | 'thinking' | 'refusal';

export interface ProviderDelta {
  /** Stream id derived from the provider's own index fields, for example `block:1`. */
  readonly stream: string;
  readonly text: string;
  readonly kind: ProviderDeltaKind;
  /** OpenAI Responses `sequence_number`, when the event carried one. */
  readonly sequenceNumber?: number;
}

export interface ProviderOptions {
  /**
   * Put in front of every derived stream id, for example `planner/`. Use it when several
   * model calls run at once, so block 0 of one call is not block 0 of another.
   */
  readonly prefix?: string;
  /** Which kinds to keep. Defaults to all of them. */
  readonly kinds?: readonly ProviderDeltaKind[];
}

export interface ProviderRecordReport {
  readonly recorder: TranscriptRecorder;
  /** Deltas admitted. */
  readonly admitted: number;
  /** Events that produced no delta: lifecycle events and shapes that were not recognized. */
  readonly ignored: number;
}

type Json = Record<string, unknown>;

function isObject(value: unknown): value is Json {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function index(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isInteger(value) && value >= 0 ? value : undefined;
}

function anthropic(event: Json): Array<Omit<ProviderDelta, 'sequenceNumber'>> {
  const at = index(event.index);
  const delta = event.delta;
  if (at === undefined || !isObject(delta)) return [];
  const stream = `block:${at}`;
  if (delta.type === 'text_delta' && typeof delta.text === 'string') {
    return [{ stream, text: delta.text, kind: 'text' }];
  }
  if (delta.type === 'input_json_delta' && typeof delta.partial_json === 'string') {
    return [{ stream, text: delta.partial_json, kind: 'tool-arguments' }];
  }
  if (delta.type === 'thinking_delta' && typeof delta.thinking === 'string') {
    return [{ stream, text: delta.thinking, kind: 'thinking' }];
  }
  return [];
}

function openaiChat(event: Json): Array<Omit<ProviderDelta, 'sequenceNumber'>> {
  const out: Array<Omit<ProviderDelta, 'sequenceNumber'>> = [];
  const choices = Array.isArray(event.choices) ? event.choices : [];
  for (const choice of choices) {
    if (!isObject(choice) || !isObject(choice.delta)) continue;
    const at = index(choice.index) ?? 0;
    const delta = choice.delta;
    if (typeof delta.content === 'string' && delta.content.length > 0) {
      out.push({ stream: `choice:${at}`, text: delta.content, kind: 'text' });
    }
    if (typeof delta.refusal === 'string' && delta.refusal.length > 0) {
      out.push({ stream: `choice:${at}:refusal`, text: delta.refusal, kind: 'refusal' });
    }
    const calls = Array.isArray(delta.tool_calls) ? delta.tool_calls : [];
    for (const call of calls) {
      if (!isObject(call) || !isObject(call.function)) continue;
      const callAt = index(call.index);
      const args = call.function.arguments;
      if (callAt === undefined || typeof args !== 'string' || args.length === 0) continue;
      out.push({ stream: `choice:${at}:tool:${callAt}`, text: args, kind: 'tool-arguments' });
    }
  }
  return out;
}

function openaiResponses(event: Json): Array<Omit<ProviderDelta, 'sequenceNumber'>> {
  const output = index(event.output_index);
  if (output === undefined || typeof event.delta !== 'string') return [];
  const content = index(event.content_index) ?? 0;
  const text = event.delta;
  switch (event.type) {
    case 'response.output_text.delta':
      return [{ stream: `output:${output}:content:${content}`, text, kind: 'text' }];
    case 'response.refusal.delta':
      return [{ stream: `output:${output}:refusal:${content}`, text, kind: 'refusal' }];
    case 'response.function_call_arguments.delta':
      return [{ stream: `output:${output}:arguments`, text, kind: 'tool-arguments' }];
    case 'response.reasoning_summary_text.delta':
      return [
        {
          stream: `output:${output}:summary:${index(event.summary_index) ?? 0}`,
          text,
          kind: 'thinking',
        },
      ];
    default:
      return [];
  }
}

/**
 * Turn one provider event into the deltas it carries. One Chat Completions chunk can
 * carry several (content plus parallel tool calls), every other shape carries at most one.
 */
export function providerDeltas(event: unknown, options: ProviderOptions = {}): ProviderDelta[] {
  if (!isObject(event)) return [];
  let found: Array<Omit<ProviderDelta, 'sequenceNumber'>>;
  if (event.type === 'content_block_delta') found = anthropic(event);
  else if (typeof event.type === 'string' && event.type.startsWith('response.')) {
    found = openaiResponses(event);
  } else if (Array.isArray(event.choices)) found = openaiChat(event);
  else found = [];

  const prefix = options.prefix ?? '';
  const kinds = options.kinds;
  const sequenceNumber = index(event.sequence_number);
  return found
    .filter((delta) => kinds === undefined || kinds.includes(delta.kind))
    .map((delta) => ({
      ...delta,
      stream: `${prefix}${delta.stream}`,
      ...(sequenceNumber === undefined ? {} : { sequenceNumber }),
    }));
}

/**
 * Read a capture into events. Accepts JSONL (one event per line) and raw server sent
 * event text (`event:` lines, `data: {...}` lines, and the `data: [DONE]` terminator).
 */
export function parseProviderCapture(text: string): unknown[] {
  if (typeof text !== 'string') {
    fail('LOG_MALFORMED', `A capture must be a string, but it is ${label(text)}.`);
  }
  const events: unknown[] = [];
  const lines = text.split(/\r?\n/);
  for (let at = 0; at < lines.length; at += 1) {
    let line = (lines[at] ?? '').trim();
    if (line.length === 0 || line.startsWith(':')) continue;
    if (/^(event|id|retry):/.test(line)) continue;
    if (line.startsWith('data:')) line = line.slice(5).trim();
    if (line.length === 0 || line === '[DONE]') continue;
    try {
      events.push(JSON.parse(line));
    } catch {
      fail(
        'LOG_MALFORMED',
        `Line ${at + 1} of the capture is not JSON: ${label(line)}. A capture that was cut ` +
          `off mid write usually ends this way. Dropping the line would give a transcript ` +
          `with missing text and nothing to mark the hole, so repair or trim the capture.`,
      );
    }
  }
  return events;
}

/** Stream ids that appear in the events, in first seen order. Use it to declare a plan. */
export function providerStreams(
  events: Iterable<unknown>,
  options: ProviderOptions = {},
): string[] {
  const seen = new Set<string>();
  for (const event of events) {
    for (const delta of providerDeltas(event, options)) seen.add(delta.stream);
  }
  return [...seen];
}

/**
 * Admit every delta in the events, in the order given, which is arrival order.
 *
 * OpenAI Responses events carry a `sequence_number` that counts up across the whole
 * response. When it goes backwards or repeats, the capture was reordered or stitched,
 * and the admission order would no longer be the order the text became visible, so this
 * refuses. Gaps are fine: events with no text use numbers too.
 */
export function admitProviderEvents(
  recorder: TranscriptRecorder,
  events: Iterable<unknown>,
  options: ProviderOptions = {},
): ProviderRecordReport {
  let admitted = 0;
  let ignored = 0;
  let lastSequence: number | undefined;
  for (const event of events) {
    const deltas = providerDeltas(event, options);
    if (deltas.length === 0) ignored += 1;
    for (const delta of deltas) {
      const sequence = delta.sequenceNumber;
      if (sequence !== undefined) {
        if (lastSequence !== undefined && sequence <= lastSequence) {
          fail(
            'SEQUENCE_BROKEN',
            `A provider event for stream ${label(delta.stream)} carries sequence_number ` +
              `${sequence} after ${lastSequence} was already admitted. The events are not in ` +
              `the order the provider sent them, so admitting them would record an interleave ` +
              `that never happened. Sort the capture by sequence_number first.`,
          );
        }
        lastSequence = sequence;
      }
      recorder.admit(delta.stream, delta.text);
      admitted += 1;
    }
  }
  return { recorder, admitted, ignored };
}

/**
 * Shortcut for a capture: find the streams, declare a plan, record everything.
 * Priorities are assigned in first seen order, so both tiebreak policies are available.
 */
export function recordProviderEvents(
  events: Iterable<unknown>,
  options: ProviderOptions & { readonly tiebreak: TiebreakPolicy },
): ProviderRecordReport & { readonly plan: MergePlan } {
  const all = [...events];
  const ids = providerStreams(all, options);
  if (ids.length === 0) {
    fail(
      'PLAN_INVALID',
      `None of the ${all.length} events carries a text delta in a shape this module reads ` +
        `(Anthropic Messages, OpenAI Chat Completions, OpenAI Responses), so there is no ` +
        `stream to declare. Check that the capture holds stream events and not final responses.`,
    );
  }
  const plan = declarePlan({
    tiebreak: options.tiebreak,
    streams: ids.map((id, priority) => ({ id, priority })),
  });
  return { ...admitProviderEvents(createRecorder(plan), all, options), plan };
}
