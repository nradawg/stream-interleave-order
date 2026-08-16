import { describe, expect, it } from 'vitest';
import {
  attribute,
  attributionRuns,
  createRecorder,
  declarePlan,
  diffOrder,
  explainOrder,
  mergeTranscript,
  stablePrefix,
  StreamInterleaveError,
  type MergePlan,
  type Transcript,
} from '../src/index.js';

const plan: MergePlan = declarePlan({
  tiebreak: 'arrival',
  streams: [
    { id: 'planner', priority: 0 },
    { id: 'searcher', priority: 1 },
  ],
});

function conversation(): Transcript {
  const recorder = createRecorder(plan);
  recorder.admit('planner', 'I will check ');
  recorder.admit('searcher', 'three sources. ');
  recorder.admit('planner', 'Two agree.');
  recorder.mergePoint('after-fanout');
  recorder.admit('searcher', ' The third is stale.');
  return mergeTranscript(recorder.toLog());
}

describe('attribution by character offset', () => {
  const transcript = conversation();

  it('renders the frames as one string', () => {
    expect(transcript.text).toBe('I will check three sources. Two agree. The third is stale.');
  });

  it('gives each frame a half open span', () => {
    const first = transcript.frames[0];
    expect(first?.start).toBe(0);
    expect(first?.end).toBe('I will check '.length);
  });

  it('attributes the first character to the first frame', () => {
    expect(attribute(transcript, 0).stream).toBe('planner');
  });

  it('attributes a character inside the second frame to the second stream', () => {
    expect(attribute(transcript, 15).stream).toBe('searcher');
  });

  it('attributes the last character correctly', () => {
    expect(attribute(transcript, transcript.text.length - 1).stream).toBe('searcher');
  });

  it('attributes the character at a boundary to the frame that owns it', () => {
    const boundary = transcript.frames[1]?.start ?? 0;
    expect(attribute(transcript, boundary).seq).toBe(0);
    expect(attribute(transcript, boundary - 1).stream).toBe('planner');
  });

  it('refuses an offset one past the end', () => {
    try {
      attribute(transcript, transcript.text.length);
      expect.unreachable('attribution should have refused');
    } catch (error) {
      expect((error as StreamInterleaveError).code).toBe('OUT_OF_RANGE');
    }
  });

  it('refuses a negative offset', () => {
    expect(() => attribute(transcript, -1)).toThrow(/outside this transcript/);
  });

  it('refuses a fractional offset', () => {
    expect(() => attribute(transcript, 1.5)).toThrow(/outside this transcript/);
  });

  it('never returns a zero width frame', () => {
    const recorder = createRecorder(plan);
    recorder.admit('planner', 'A');
    recorder.admit('searcher', '');
    recorder.admit('planner', 'B');
    const withEmpty = mergeTranscript(recorder.toLog());
    expect(attribute(withEmpty, 1).stream).toBe('planner');
    expect(attribute(withEmpty, 1).seq).toBe(1);
  });

  it('attributes every character in the transcript to some frame', () => {
    for (let offset = 0; offset < transcript.text.length; offset += 1) {
      const frame = attribute(transcript, offset);
      expect(transcript.text[offset]).toBe(frame.text[offset - frame.start]);
    }
  });
});

describe('attribution runs', () => {
  it('merges adjacent frames from the same stream into one span', () => {
    const recorder = createRecorder(plan);
    recorder.admit('planner', 'one ');
    recorder.admit('planner', 'two ');
    recorder.admit('searcher', 'three');
    const runs = attributionRuns(mergeTranscript(recorder.toLog()));
    expect(runs).toHaveLength(2);
    expect(runs[0]).toEqual({ stream: 'planner', start: 0, end: 8, frames: 2 });
    expect(runs[1]?.stream).toBe('searcher');
  });

  it('does not merge across a different stream in between', () => {
    const runs = attributionRuns(conversation());
    expect(runs.map((run) => run.stream)).toEqual([
      'planner',
      'searcher',
      'planner',
      'searcher',
    ]);
  });

  it('skips zero width frames rather than emitting empty runs', () => {
    const recorder = createRecorder(plan);
    recorder.admit('planner', 'A');
    recorder.admit('searcher', '');
    recorder.admit('planner', 'B');
    const runs = attributionRuns(mergeTranscript(recorder.toLog()));
    expect(runs).toHaveLength(1);
    expect(runs[0]).toEqual({ stream: 'planner', start: 0, end: 2, frames: 2 });
  });

  it('covers the whole transcript with no gaps', () => {
    const transcript = conversation();
    const runs = attributionRuns(transcript);
    let cursor = 0;
    for (const run of runs) {
      expect(run.start).toBe(cursor);
      cursor = run.end;
    }
    expect(cursor).toBe(transcript.text.length);
  });

  it('returns nothing for an empty transcript', () => {
    expect(attributionRuns(mergeTranscript(createRecorder(plan).toLog()))).toEqual([]);
  });
});

describe('explainOrder names the field that decided', () => {
  const transcript = conversation();

  it('cites the merge point when the frames are in different rounds', () => {
    const explanation = explainOrder(transcript, 0, 3);
    expect(explanation.reason).toBe('merge-point');
    expect(explanation.detail).toMatch(/after-fanout/);
  });

  it('cites sequence when both frames come from one stream', () => {
    const explanation = explainOrder(transcript, 0, 2);
    expect(explanation.reason).toBe('sequence');
    expect(explanation.detail).toMatch(/regardless of policy/);
  });

  it('cites arrival for concurrent frames under the arrival policy', () => {
    const explanation = explainOrder(transcript, 0, 1);
    expect(explanation.reason).toBe('arrival');
    expect(explanation.detail).toMatch(/admission ordinal 0 precedes 1/);
  });

  it('cites priority for the same pair under the priority policy', () => {
    const recorder = createRecorder(plan);
    recorder.admit('searcher', 'B');
    recorder.admit('planner', 'A');
    const byPriority = mergeTranscript(recorder.toLog(), { tiebreak: 'priority' });
    const explanation = explainOrder(byPriority, 0, 1);
    expect(explanation.reason).toBe('priority');
    expect(explanation.detail).toMatch(/no matter which\s+arrived first/);
  });

  it('normalises the argument order', () => {
    expect(explainOrder(transcript, 3, 0)).toEqual(explainOrder(transcript, 0, 3));
  });

  it('refuses a position that is not in the transcript', () => {
    expect(() => explainOrder(transcript, 0, 99)).toThrow(/not in this transcript/);
  });

  it('refuses to explain a frame against itself', () => {
    expect(() => explainOrder(transcript, 1, 1)).toThrow(/does not sort before itself/);
  });

  it('counts every barrier crossed between two frames', () => {
    const recorder = createRecorder(plan);
    recorder.admit('planner', 'A');
    recorder.mergePoint('one');
    recorder.mergePoint('two');
    recorder.admit('planner', 'B');
    const explanation = explainOrder(mergeTranscript(recorder.toLog()), 0, 1);
    expect(explanation.detail).toMatch(/2 merge points/);
  });
});

describe('diffOrder and stablePrefix', () => {
  it('returns null for a transcript compared with itself', () => {
    const transcript = conversation();
    expect(diffOrder(transcript, transcript)).toBeNull();
  });

  it('reports a content change as content, not as a reordering', () => {
    const first = createRecorder(plan);
    first.admit('planner', 'A');
    const second = createRecorder(plan);
    second.admit('planner', 'Z');
    const difference = diffOrder(mergeTranscript(first.toLog()), mergeTranscript(second.toLog()));
    expect(difference?.note).toMatch(/the content changed rather than the order/);
  });

  it('reports a dropped frame as a length difference', () => {
    const long = createRecorder(plan);
    long.admit('planner', 'A');
    long.admit('planner', 'B');
    const short = createRecorder(plan);
    short.admit('planner', 'A');
    const difference = diffOrder(mergeTranscript(long.toLog()), mergeTranscript(short.toLog()));
    expect(difference?.index).toBe(1);
    expect(difference?.right).toBeNull();
    expect(difference?.note).toMatch(/dropped frame, not a\s+reordering/);
  });

  it('counts a shared prefix that ends mid frame', () => {
    const first = createRecorder(plan);
    first.admit('planner', 'hello world');
    const second = createRecorder(plan);
    second.admit('planner', 'hello there');
    const prefix = stablePrefix(mergeTranscript(first.toLog()), mergeTranscript(second.toLog()));
    expect(prefix.frames).toBe(0);
    expect(prefix.chars).toBe('hello '.length);
    expect(prefix.diverged).toBe(true);
  });

  it('reports no divergence for two identical runs', () => {
    const first = createRecorder(plan);
    first.admit('planner', 'A');
    const second = createRecorder(plan);
    second.admit('planner', 'A');
    const prefix = stablePrefix(mergeTranscript(first.toLog()), mergeTranscript(second.toLog()));
    expect(prefix).toEqual({ frames: 1, chars: 1, diverged: false });
  });

  it('treats a longer transcript with a matching prefix as diverged', () => {
    const long = createRecorder(plan);
    long.admit('planner', 'A');
    long.admit('planner', 'B');
    const short = createRecorder(plan);
    short.admit('planner', 'A');
    const prefix = stablePrefix(mergeTranscript(long.toLog()), mergeTranscript(short.toLog()));
    expect(prefix.frames).toBe(1);
    expect(prefix.diverged).toBe(true);
  });

  it('separates an order change from a content change by digest', () => {
    const recorder = createRecorder(plan);
    recorder.admit('planner', 'A');
    recorder.admit('searcher', 'B');
    const log = recorder.toLog();
    const arrival = mergeTranscript(log, { tiebreak: 'arrival' });
    const priority = mergeTranscript(log, { tiebreak: 'priority' });
    expect(arrival.orderDigest).not.toBe(priority.orderDigest);

    const other = createRecorder(plan);
    other.admit('planner', 'A');
    other.admit('searcher', 'different');
    const changedContent = mergeTranscript(other.toLog());
    expect(changedContent.textDigest).not.toBe(arrival.textDigest);
  });

  it('gives the same order digest to two runs with different text but the same interleave', () => {
    const first = createRecorder(plan);
    first.admit('planner', 'A');
    first.admit('searcher', 'B');
    const second = createRecorder(plan);
    second.admit('planner', 'X');
    second.admit('searcher', 'Y');
    expect(mergeTranscript(second.toLog()).orderDigest).toBe(
      mergeTranscript(first.toLog()).orderDigest,
    );
  });
});
