/**
 * stream-interleave-order: failure surface.
 *
 * One error class carrying a machine readable code. Callers merging logs collected from
 * many runs need to distinguish "this log was written before arrival ordinals existed"
 * from "this log is corrupt", and the only stable way to do that is a code, because
 * matching on message text turns every wording improvement into a breaking change.
 */

export type StreamInterleaveErrorCode =
  /** The stream declarations or the tiebreak policy do not describe a usable plan. */
  | 'PLAN_INVALID'
  /** A frame named a stream the plan never declared, so it has no rank and no place. */
  | 'STREAM_UNKNOWN'
  /** Per stream sequence numbers are missing, repeated, or out of order. */
  | 'SEQUENCE_BROKEN'
  /** A merge point label is unusable or repeated. */
  | 'MERGE_POINT_INVALID'
  /** The log is not the shape a log has to be, independent of its ordering evidence. */
  | 'LOG_MALFORMED'
  /** Arrival ordering was requested from a log that did not record arrival ordinals. */
  | 'ARRIVAL_MISSING'
  /** Arrival ordinals exist but contradict each other or the sequence numbers. */
  | 'ARRIVAL_CORRUPT'
  /** The requested order is not derivable from the data the log carries. */
  | 'ORDER_UNDEFINED'
  /** An index or a character offset falls outside the transcript. */
  | 'OUT_OF_RANGE';

export class StreamInterleaveError extends Error {
  readonly code: StreamInterleaveErrorCode;

  constructor(code: StreamInterleaveErrorCode, message: string) {
    super(message);
    this.name = 'StreamInterleaveError';
    this.code = code;
  }
}

export function fail(code: StreamInterleaveErrorCode, message: string): never {
  throw new StreamInterleaveError(code, message);
}

/**
 * Render an untrusted value for an error message.
 *
 * Log payloads arrive from disk and from other processes, so a value quoted into a
 * message can be a megabyte of text, a control character, or not a string at all.
 * Truncating and quoting keeps the message readable and keeps a hostile stream id from
 * rewriting the rest of the line with a newline.
 */
export function label(value: unknown): string {
  if (typeof value === 'string') {
    const quoted = JSON.stringify(value.length > 60 ? `${value.slice(0, 60)}...` : value);
    return quoted;
  }
  if (value === null) return 'null';
  if (value === undefined) return 'undefined';
  if (typeof value === 'number' || typeof value === 'boolean' || typeof value === 'bigint') {
    return String(value);
  }
  if (Array.isArray(value)) return `an array of length ${value.length}`;
  return `a value of type ${typeof value}`;
}

/** Join names for a sentence, so error text reads as prose rather than as a dumped array. */
export function listing(values: readonly string[]): string {
  if (values.length === 0) return 'none';
  if (values.length === 1) return label(values[0] ?? '');
  const quoted = values.map((value) => label(value));
  const last = quoted[quoted.length - 1] ?? '';
  return `${quoted.slice(0, -1).join(', ')} and ${last}`;
}
