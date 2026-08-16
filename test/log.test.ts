import { describe, expect, it } from 'vitest';
import {
  buildLog,
  createRecorder,
  declarePlan,
  logHasArrivals,
  mergeTranscript,
  parseLog,
  roundCount,
  serializeLog,
  StreamInterleaveError,
  validateLog,
  type MergeLog,
  type MergePlan,
} from '../src/index.js';

const plan: MergePlan = declarePlan({
  tiebreak: 'arrival',
  streams: [
    { id: 'planner', priority: 0 },
    { id: 'searcher', priority: 1 },
  ],
});

type RawLog = {
  version: number;
  plan: { tiebreak: string; streams: { id: string; priority: number | null }[] };
  mergePoints: string[];
  streams: { stream: string; frames: { seq: number; round: number; arrival: number | null; text: string }[] }[];
};

function sampleLog(): MergeLog {
  const recorder = createRecorder(plan);
  recorder.admit('planner', 'A');
  recorder.admit('searcher', 'B');
  recorder.admit('planner', 'C');
  recorder.mergePoint('after-fanout');
  recorder.admit('searcher', 'D');
  return recorder.toLog();
}

function raw(): RawLog {
  return JSON.parse(serializeLog(sampleLog())) as RawLog;
}

function codeOf(run: () => unknown): string {
  try {
    run();
  } catch (error) {
    if (error instanceof StreamInterleaveError) return error.code;
    throw error;
  }
  throw new Error('expected the call to throw');
}

describe('a log round trips exactly', () => {
  it('parses back to an equal log', () => {
    const log = sampleLog();
    expect(parseLog(serializeLog(log))).toEqual(log);
  });

  it('reserializes to the same bytes', () => {
    const text = serializeLog(sampleLog());
    expect(serializeLog(parseLog(text))).toBe(text);
  });

  it('rebuilds the plan digest from the embedded declarations', () => {
    expect(parseLog(serializeLog(sampleLog())).plan.digest).toBe(plan.digest);
  });

  it('accepts an already parsed object as well as text', () => {
    expect(parseLog(raw())).toEqual(sampleLog());
  });

  it('reports the round count as one more than the barrier count', () => {
    expect(roundCount(sampleLog())).toBe(2);
  });

  it('reports that the log carries arrival evidence', () => {
    expect(logHasArrivals(sampleLog())).toBe(true);
  });

  it('writes one section per declared stream, in identifier order', () => {
    expect(sampleLog().streams.map((section) => section.stream)).toEqual([
      'planner',
      'searcher',
    ]);
  });

  it('round trips a plan with no priorities', () => {
    const unranked = declarePlan({ tiebreak: 'arrival', streams: [{ id: 'only' }] });
    const recorder = createRecorder(unranked);
    recorder.admit('only', 'text');
    const parsed = parseLog(serializeLog(recorder.toLog()));
    expect(parsed.plan.streams[0]?.priority).toBeNull();
    expect(parsed.plan.digest).toBe(unranked.digest);
  });
});

describe('parseLog refuses input that is not a log', () => {
  it('rejects truncated JSON and says why a partial log cannot be merged', () => {
    const text = serializeLog(sampleLog());
    expect(() => parseLog(text.slice(0, text.length - 20))).toThrow(/not valid JSON/);
  });

  it('rejects a JSON array', () => {
    expect(codeOf(() => parseLog('[]'))).toBe('LOG_MALFORMED');
  });

  it('rejects null', () => {
    expect(codeOf(() => parseLog(null))).toBe('LOG_MALFORMED');
  });

  it('rejects a version this build does not read', () => {
    const document = raw();
    document.version = 2;
    expect(() => parseLog(document)).toThrow(/version 2 but this build reads version 1/);
  });

  it('rejects a log with no embedded plan', () => {
    const document = raw() as unknown as Record<string, unknown>;
    delete document['plan'];
    expect(() => parseLog(document)).toThrow(/every log embeds the plan/);
  });

  it('rejects an embedded plan whose streams are not an array', () => {
    const document = raw() as unknown as { plan: { streams: unknown } };
    document.plan.streams = {};
    expect(codeOf(() => parseLog(document))).toBe('LOG_MALFORMED');
  });

  it('rejects an embedded plan entry that is not an object', () => {
    const document = raw() as unknown as { plan: { streams: unknown[] } };
    document.plan.streams = ['planner', 'searcher'];
    expect(() => parseLog(document)).toThrow(/must be an object with an id/);
  });

  it('rejects a priority that is neither a number nor null', () => {
    const document = raw() as unknown as { plan: { streams: { priority: unknown }[] } };
    const first = document.plan.streams[0];
    if (first !== undefined) first.priority = 'high';
    expect(() => parseLog(document)).toThrow(/neither a number nor null/);
  });

  it('rejects a missing mergePoints field', () => {
    const document = raw() as unknown as Record<string, unknown>;
    delete document['mergePoints'];
    expect(() => parseLog(document)).toThrow(/must be an array of\s+labels/);
  });

  it('rejects a merge point label that is not a string', () => {
    const document = raw();
    document.mergePoints = [42 as unknown as string];
    expect(codeOf(() => parseLog(document))).toBe('MERGE_POINT_INVALID');
  });

  it('rejects a missing streams field', () => {
    const document = raw() as unknown as Record<string, unknown>;
    delete document['streams'];
    expect(() => parseLog(document)).toThrow(/one\s+section per declared stream/);
  });

  it('rejects a section that is not an object', () => {
    const document = raw() as unknown as { streams: unknown[] };
    document.streams = ['planner'];
    expect(codeOf(() => parseLog(document))).toBe('LOG_MALFORMED');
  });

  it('rejects a section whose frames are not an array', () => {
    const document = raw() as unknown as { streams: { frames: unknown }[] };
    const first = document.streams[0];
    if (first !== undefined) first.frames = null;
    expect(() => parseLog(document)).toThrow(/must be an array, empty when the stream/);
  });

  it('rejects a frame that is not an object', () => {
    const document = raw() as unknown as { streams: { frames: unknown[] }[] };
    const first = document.streams[0];
    if (first !== undefined) first.frames = ['A'];
    expect(() => parseLog(document)).toThrow(/must\s+be an object with seq, round/);
  });

  it('rejects a frame whose text is not a string', () => {
    const document = raw() as unknown as { streams: { frames: { text: unknown }[] }[] };
    const frame = document.streams[0]?.frames[0];
    if (frame !== undefined) frame.text = 12;
    expect(() => parseLog(document)).toThrow(/Serialize the payload/);
  });

  it('rejects a fractional ordinal', () => {
    const document = raw();
    const frame = document.streams[0]?.frames[0];
    if (frame !== undefined) frame.arrival = 1.5;
    expect(() => parseLog(document)).toThrow(/non negative safe integer/);
  });

  it('rejects a negative ordinal', () => {
    const document = raw();
    const frame = document.streams[0]?.frames[0];
    if (frame !== undefined) frame.round = -1;
    expect(() => parseLog(document)).toThrow(/non negative safe integer/);
  });
});

describe('validateLog catches logs that would merge into a plausible lie', () => {
  it('rejects a gap in a stream sequence', () => {
    const document = raw();
    const frames = document.streams[0]?.frames;
    if (frames !== undefined) frames.splice(0, 1);
    expect(codeOf(() => parseLog(document))).toBe('SEQUENCE_BROKEN');
  });

  it('rejects frames stored out of sequence order inside a section', () => {
    const document = raw();
    const section = document.streams[0];
    if (section !== undefined) section.frames = section.frames.slice().reverse();
    expect(() => parseLog(document)).toThrow(/dense and start at zero/);
  });

  it('rejects a repeated sequence number', () => {
    const document = raw();
    const frames = document.streams[0]?.frames;
    const first = frames?.[0];
    if (frames !== undefined && first !== undefined) frames.splice(1, 0, { ...first, arrival: 9 });
    expect(codeOf(() => parseLog(document))).toBe('SEQUENCE_BROKEN');
  });

  it('rejects a frame in a round the log does not have', () => {
    const document = raw();
    const frame = document.streams[0]?.frames[0];
    if (frame !== undefined) frame.round = 7;
    expect(() => parseLog(document)).toThrow(/claims round 7/);
  });

  it('rejects a stream that moves back across a barrier', () => {
    const document = raw();
    const frames = document.streams[0]?.frames;
    const first = frames?.[0];
    const second = frames?.[1];
    if (first !== undefined && second !== undefined) {
      first.round = 1;
      second.round = 0;
    }
    expect(() => parseLog(document)).toThrow(/cannot move\s+back across a merge point/);
  });

  it('rejects a section for an undeclared stream', () => {
    const document = raw();
    document.streams.push({ stream: 'ghost', frames: [] });
    expect(codeOf(() => parseLog(document))).toBe('STREAM_UNKNOWN');
  });

  it('rejects a log missing a section for a declared stream', () => {
    const document = raw();
    document.streams = document.streams.slice(0, 1);
    expect(() => parseLog(document)).toThrow(/no section for the declared stream/);
  });

  it('rejects two sections for one stream', () => {
    const document = raw();
    const first = document.streams[0];
    if (first !== undefined) document.streams.push({ stream: first.stream, frames: [] });
    expect(() => parseLog(document)).toThrow(/two sections for the same stream/);
  });

  it('rejects a repeated merge point label', () => {
    const document = raw();
    document.mergePoints = ['same', 'same'];
    expect(codeOf(() => parseLog(document))).toBe('MERGE_POINT_INVALID');
  });

  it('rejects a duplicate arrival ordinal', () => {
    const document = raw();
    const frame = document.streams[1]?.frames[0];
    if (frame !== undefined) frame.arrival = 0;
    expect(() => parseLog(document)).toThrow(/leaves two frames tied/);
  });

  it('rejects an arrival ordinal that goes backwards within one stream', () => {
    const document = raw();
    const frames = document.streams[0]?.frames;
    const first = frames?.[0];
    const second = frames?.[1];
    if (first !== undefined && second !== undefined) {
      first.arrival = 50;
      second.arrival = 40;
    }
    expect(codeOf(() => parseLog(document))).toBe('ARRIVAL_CORRUPT');
  });

  it('rejects a log where only some frames carry an arrival ordinal', () => {
    const document = raw();
    const frame = document.streams[0]?.frames[0];
    if (frame !== undefined) frame.arrival = null;
    expect(() => parseLog(document)).toThrow(/part recorded and part invented/);
  });

  it('rejects arrival ordinals that straddle a barrier', () => {
    const document = raw();
    // Every ordinal stays unique and monotone within its own stream, so only the
    // barrier check can catch this: the round 1 frame lands inside round 0's range.
    const lastOfRoundZero = document.streams[0]?.frames[1];
    const firstOfRoundOne = document.streams[1]?.frames[1];
    if (lastOfRoundZero !== undefined) lastOfRoundZero.arrival = 5;
    if (firstOfRoundOne !== undefined) firstOfRoundOne.arrival = 3;
    expect(() => parseLog(document)).toThrow(/barrier no longer\s+separates anything/);
  });

  it('accepts arrival ordinals with gaps, since a filtered log is still ordered', () => {
    const document = raw();
    for (const section of document.streams) {
      for (const frame of section.frames) {
        if (frame.arrival !== null) frame.arrival *= 10;
      }
    }
    expect(mergeTranscript(parseLog(document)).text).toBe('ABCD');
  });

  it('runs on logs built in memory, not only on logs read from disk', () => {
    const broken: MergeLog = {
      version: 1,
      plan,
      mergePoints: [],
      streams: [
        { stream: 'planner', frames: [{ seq: 3, round: 0, arrival: 0, text: 'A' }] },
        { stream: 'searcher', frames: [] },
      ],
    };
    expect(codeOf(() => validateLog(broken))).toBe('SEQUENCE_BROKEN');
    expect(codeOf(() => mergeTranscript(broken))).toBe('SEQUENCE_BROKEN');
    expect(codeOf(() => serializeLog(broken))).toBe('SEQUENCE_BROKEN');
  });

  it('catches an ordering field that contradicts the sequence numbers', () => {
    // Ordering this by arrival would emit a stream's second frame before its first,
    // which is the one kind of wrongness a reader would never spot in the output.
    const contradictory: MergeLog = {
      version: 1,
      plan,
      mergePoints: [],
      streams: [
        {
          stream: 'planner',
          frames: [
            { seq: 0, round: 0, arrival: 5, text: 'first' },
            { seq: 1, round: 0, arrival: 1, text: 'second' },
          ],
        },
        { stream: 'searcher', frames: [] },
      ],
    };
    expect(codeOf(() => mergeTranscript(contradictory))).toBe('ARRIVAL_CORRUPT');
  });
});

describe('buildLog', () => {
  it('refuses a frame from a stream the plan does not declare', () => {
    expect(
      codeOf(() =>
        buildLog(plan, [{ stream: 'ghost', seq: 0, round: 0, arrival: 0, text: 'A' }], []),
      ),
    ).toBe('STREAM_UNKNOWN');
  });

  it('creates an empty section for a declared stream that produced nothing', () => {
    const log = buildLog(plan, [{ stream: 'planner', seq: 0, round: 0, arrival: 0, text: 'A' }], []);
    expect(log.streams.map((section) => section.frames.length)).toEqual([1, 0]);
  });

  it('sorts sections by stream id no matter what order frames arrive in', () => {
    const log = buildLog(
      plan,
      [
        { stream: 'searcher', seq: 0, round: 0, arrival: 1, text: 'B' },
        { stream: 'planner', seq: 0, round: 0, arrival: 0, text: 'A' },
      ],
      [],
    );
    expect(log.streams.map((section) => section.stream)).toEqual(['planner', 'searcher']);
  });
});
