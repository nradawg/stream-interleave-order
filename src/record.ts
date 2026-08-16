/**
 * stream-interleave-order: the live recorder.
 *
 * The recorder is the only place that knows arrival order, so it is the only place that
 * can write it down. Everything downstream reads a log, and a log that did not capture
 * the admission ordinal here can never recover it: by the time frames are grouped per
 * stream on disk, the interleave is gone and no amount of timestamp resolution brings it
 * back, because the ties that matter are ties.
 */

import { fail, label, listing } from './errors.js';
import { planStream, streamIds, type MergePlan } from './plan.js';
import {
  assertMergePointLabel,
  buildLog,
  type MergeLog,
  type RecordedFrame,
} from './log.js';

export interface AdmitOptions {
  /**
   * The sequence number the producer believes this frame has. When supplied it is
   * checked against the recorder's own counter rather than trusted, which turns a
   * dropped or duplicated frame into an error at the moment it happens instead of a
   * silently short transcript hours later.
   */
  readonly seq?: number;
}

export class TranscriptRecorder {
  readonly plan: MergePlan;

  #frames: RecordedFrame[] = [];
  #nextSeq = new Map<string, number>();
  #mergePoints: string[] = [];
  #round = 0;
  #nextArrival = 0;

  constructor(plan: MergePlan) {
    this.plan = plan;
    for (const id of streamIds(plan)) this.#nextSeq.set(id, 0);
  }

  /** Frames admitted so far, in admission order. */
  frames(): readonly RecordedFrame[] {
    return this.#frames.slice();
  }

  /** Merge point labels crossed so far, in order. */
  mergePoints(): readonly string[] {
    return this.#mergePoints.slice();
  }

  /** Current round index. Zero until the first merge point is crossed. */
  get round(): number {
    return this.#round;
  }

  get size(): number {
    return this.#frames.length;
  }

  /**
   * Accept one delta from one stream.
   *
   * Admission is the ordering event, not the moment the producer generated the text.
   * A wall clock stamp taken here would be the same value for every frame in a burst,
   * and every one of those ties would then be broken by whatever order the sort happened
   * to visit them in. The ordinal is monotone by construction, so there are no ties to
   * break.
   */
  admit(stream: string, text: string, options: AdmitOptions = {}): RecordedFrame {
    const resolved = planStream(this.plan, stream);
    if (resolved === undefined) {
      fail(
        'STREAM_UNKNOWN',
        `The recorder was handed a frame for the stream ${label(stream)}, which the plan ` +
          `does not declare. The plan declares ${listing(streamIds(this.plan))}. Accepting ` +
          `it would give the transcript a participant with no rank and no section in the ` +
          `log, so declare the stream in the plan before it emits.`,
      );
    }
    if (typeof text !== 'string') {
      fail(
        'LOG_MALFORMED',
        `The frame admitted for stream ${label(stream)} has ${label(text)} for its text, but ` +
          `a frame carries text. Attribution works on character offsets, so a frame with no ` +
          `length cannot be pointed at. Serialize the payload before admitting it.`,
      );
    }

    const expected = this.#nextSeq.get(stream) ?? 0;
    if (options.seq !== undefined && options.seq !== expected) {
      fail(
        'SEQUENCE_BROKEN',
        `Stream ${label(stream)} delivered sequence number ${label(options.seq)} where ` +
          `${expected} was expected. ${
            typeof options.seq === 'number' && options.seq > expected
              ? `The frames in between never arrived, so the transcript would be missing ` +
                `text with nothing to mark the hole.`
              : `That position has already been recorded, so admitting it again would ` +
                `duplicate text and shift every later attribution.`
          } Buffer the stream and admit its frames in sequence order, which is also what ` +
          `keeps the admission ordinal consistent with each stream's own order.`,
      );
    }

    const frame: RecordedFrame = {
      stream,
      seq: expected,
      round: this.#round,
      arrival: this.#nextArrival,
      text,
    };
    this.#nextArrival += 1;
    this.#nextSeq.set(stream, expected + 1);
    this.#frames.push(frame);
    return frame;
  }

  /**
   * Close the current round and open the next one.
   *
   * A merge point is a barrier rather than a marker. Nothing admitted after it can sort
   * before anything admitted before it under either policy, which is what makes the
   * choice between arrival and priority a local question about concurrent frames instead
   * of a question about the whole run.
   */
  mergePoint(labelText: string): number {
    const checked = assertMergePointLabel(labelText, 'The merge point label');
    if (this.#mergePoints.includes(checked)) {
      fail(
        'MERGE_POINT_INVALID',
        `The merge point ${label(checked)} has already been crossed in this run. Two ` +
          `barriers with one name cannot be told apart when a reader asks which barrier put ` +
          `one frame ahead of another. Number the barriers, or name them after the step that ` +
          `follows them.`,
      );
    }
    this.#mergePoints.push(checked);
    this.#round += 1;
    return this.#round;
  }

  /**
   * Freeze what has been admitted into a log.
   *
   * The log groups frames per stream on purpose. That is the shape a real writer
   * produces, and producing it here means the replay path is exercised against the
   * hostile format rather than against a conveniently ordered one.
   */
  toLog(): MergeLog {
    return buildLog(this.plan, this.#frames, this.#mergePoints);
  }
}

export function createRecorder(plan: MergePlan): TranscriptRecorder {
  return new TranscriptRecorder(plan);
}
