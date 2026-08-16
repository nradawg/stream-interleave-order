import { describe, expect, it } from 'vitest';
import {
  buildLog,
  comparePolicies,
  createRecorder,
  declarePlan,
  diffOrder,
  mergeTranscript,
  orderKeyFor,
  parseLog,
  replayTranscript,
  serializeLog,
  stablePrefix,
  StreamInterleaveError,
  type MergePlan,
} from '../src/index.js';

function twoStreamPlan(tiebreak: 'arrival' | 'priority' = 'arrival'): MergePlan {
  return declarePlan({
    tiebreak,
    streams: [
      { id: 'planner', priority: 0 },
      { id: 'searcher', priority: 1 },
    ],
  });
}

/** An interleaved run: the two streams take turns, which is where the policies differ. */
function interleavedRun(plan: MergePlan) {
  const recorder = createRecorder(plan);
  recorder.admit('planner', 'A');
  recorder.admit('searcher', 'B');
  recorder.admit('planner', 'C');
  recorder.admit('searcher', 'D');
  return recorder;
}

/**
 * The naive merge: stamp a wall clock time on arrival, append, stable sort at the end.
 * Millisecond resolution means every frame in a burst carries the same stamp, so the
 * sort never actually compares anything and the result is whatever order the rows were
 * pushed in.
 */
function naiveMerge(rows: readonly { stream: string; text: string; at: number }[]): string {
  return rows
    .slice()
    .sort((left, right) => left.at - right.at)
    .map((row) => row.text)
    .join('');
}

describe('the naive merge disagrees with itself between live and replay', () => {
  const liveOrder = [
    { stream: 'planner', text: 'A', at: 1_000 },
    { stream: 'searcher', text: 'B', at: 1_000 },
    { stream: 'planner', text: 'C', at: 1_000 },
    { stream: 'searcher', text: 'D', at: 1_000 },
  ];
  // A log is written grouped per stream, because each producer flushes its own frames.
  const replayOrder = [
    { stream: 'planner', text: 'A', at: 1_000 },
    { stream: 'planner', text: 'C', at: 1_000 },
    { stream: 'searcher', text: 'B', at: 1_000 },
    { stream: 'searcher', text: 'D', at: 1_000 },
  ];

  it('produces the live interleave when fed rows in arrival order', () => {
    expect(naiveMerge(liveOrder)).toBe('ABCD');
  });

  it('produces a different transcript from the same run replayed from a grouped log', () => {
    expect(naiveMerge(replayOrder)).toBe('ACBD');
    expect(naiveMerge(replayOrder)).not.toBe(naiveMerge(liveOrder));
  });

  it('this module produces the same transcript from both, because it never uses input order', () => {
    const recorder = interleavedRun(twoStreamPlan('arrival'));
    const log = recorder.toLog();
    const live = mergeTranscript(log);

    const grouped = parseLog(serializeLog(log));
    const replayed = mergeTranscript(grouped);

    expect(live.text).toBe('ABCD');
    expect(replayed.text).toBe('ABCD');
    expect(replayed.orderDigest).toBe(live.orderDigest);
  });
});

describe('replay reproduces the live transcript exactly', () => {
  it('matches text, order digest, and text digest', () => {
    const recorder = interleavedRun(twoStreamPlan('arrival'));
    const live = mergeTranscript(recorder.toLog());
    const replayed = replayTranscript(serializeLog(recorder.toLog()));

    expect(replayed.text).toBe(live.text);
    expect(replayed.orderDigest).toBe(live.orderDigest);
    expect(replayed.textDigest).toBe(live.textDigest);
    expect(replayed.planDigest).toBe(live.planDigest);
  });

  it('matches frame by frame, including stream, sequence, round, and offsets', () => {
    const recorder = interleavedRun(twoStreamPlan('arrival'));
    recorder.mergePoint('after-fanout');
    recorder.admit('planner', 'E');
    const live = mergeTranscript(recorder.toLog());
    const replayed = replayTranscript(serializeLog(recorder.toLog()));

    expect(replayed.frames).toEqual(live.frames);
  });

  it('reports no order diff between the live and replayed transcripts', () => {
    const recorder = interleavedRun(twoStreamPlan('arrival'));
    const live = mergeTranscript(recorder.toLog());
    const replayed = replayTranscript(serializeLog(recorder.toLog()));
    expect(diffOrder(live, replayed)).toBeNull();
  });

  it('serializes to identical bytes for the same run', () => {
    const recorder = interleavedRun(twoStreamPlan('arrival'));
    expect(serializeLog(recorder.toLog())).toBe(serializeLog(recorder.toLog()));
  });

  it('keeps the full prompt cache prefix across a replay', () => {
    const recorder = interleavedRun(twoStreamPlan('arrival'));
    const live = mergeTranscript(recorder.toLog());
    const replayed = replayTranscript(serializeLog(recorder.toLog()));
    const prefix = stablePrefix(live, replayed);
    expect(prefix.diverged).toBe(false);
    expect(prefix.frames).toBe(live.frames.length);
    expect(prefix.chars).toBe(live.text.length);
  });
});

describe('the merged order does not depend on how the log is laid out', () => {
  it('ignores the order sections appear in the file', () => {
    const recorder = interleavedRun(twoStreamPlan('arrival'));
    const expected = mergeTranscript(recorder.toLog());

    const raw = JSON.parse(serializeLog(recorder.toLog())) as Record<string, unknown>;
    const sections = raw['streams'] as unknown[];
    raw['streams'] = sections.slice().reverse();

    const shuffled = mergeTranscript(parseLog(raw));
    expect(shuffled.text).toBe(expected.text);
    expect(shuffled.orderDigest).toBe(expected.orderDigest);
  });

  it('ignores the order frames were handed to the log builder', () => {
    const plan = twoStreamPlan('arrival');
    const recorder = interleavedRun(plan);
    const forward = mergeTranscript(recorder.toLog());

    const reversed = buildLog(plan, recorder.frames().slice().reverse(), recorder.mergePoints());
    expect(serializeLog(reversed)).toBe(serializeLog(recorder.toLog()));
    expect(mergeTranscript(reversed).orderDigest).toBe(forward.orderDigest);
  });

  it('produces the same digest for two separate runs that admitted the same frames', () => {
    const first = interleavedRun(twoStreamPlan('arrival'));
    const second = interleavedRun(twoStreamPlan('arrival'));
    expect(mergeTranscript(second.toLog()).orderDigest).toBe(
      mergeTranscript(first.toLog()).orderDigest,
    );
  });
});

describe('the two policies are a real choice, not a detail', () => {
  it('renders a different transcript under each policy', () => {
    const log = interleavedRun(twoStreamPlan('arrival')).toLog();
    expect(mergeTranscript(log, { tiebreak: 'arrival' }).text).toBe('ABCD');
    expect(mergeTranscript(log, { tiebreak: 'priority' }).text).toBe('ACBD');
  });

  it('reports where the policies first disagree', () => {
    const log = interleavedRun(twoStreamPlan('arrival')).toLog();
    const divergence = comparePolicies(log);
    expect(divergence).not.toBeNull();
    expect(divergence?.index).toBe(1);
    expect(divergence?.left?.stream).toBe('searcher');
    expect(divergence?.right?.stream).toBe('planner');
  });

  it('reports no disagreement when the streams never actually interleave', () => {
    const recorder = createRecorder(twoStreamPlan('arrival'));
    recorder.admit('planner', 'A');
    recorder.admit('planner', 'B');
    recorder.admit('searcher', 'C');
    expect(comparePolicies(recorder.toLog())).toBeNull();
  });

  it('keeps the same text under both policies while the order digest changes', () => {
    const log = interleavedRun(twoStreamPlan('arrival')).toLog();
    const arrival = mergeTranscript(log, { tiebreak: 'arrival' });
    const priority = mergeTranscript(log, { tiebreak: 'priority' });
    expect(arrival.text.split('').sort().join('')).toBe(priority.text.split('').sort().join(''));
    expect(arrival.orderDigest).not.toBe(priority.orderDigest);
  });

  it('collapses the cache prefix to the first frame that moved', () => {
    const log = interleavedRun(twoStreamPlan('arrival')).toLog();
    const prefix = stablePrefix(
      mergeTranscript(log, { tiebreak: 'arrival' }),
      mergeTranscript(log, { tiebreak: 'priority' }),
    );
    expect(prefix.diverged).toBe(true);
    expect(prefix.frames).toBe(1);
    expect(prefix.chars).toBe(1);
  });

  it('uses the policy recorded in the log when the caller does not override', () => {
    const log = interleavedRun(twoStreamPlan('priority')).toLog();
    expect(mergeTranscript(log).tiebreak).toBe('priority');
    expect(mergeTranscript(log).text).toBe('ACBD');
  });

  it('refuses a tiebreak it does not implement', () => {
    const log = interleavedRun(twoStreamPlan('arrival')).toLog();
    expect(() => mergeTranscript(log, { tiebreak: 'timestamp' as 'arrival' })).toThrow(
      /not a policy this module implements/,
    );
  });
});

describe('arrival ordering is refused when the evidence is not in the log', () => {
  function stripArrivals(serialized: string): unknown {
    const raw = JSON.parse(serialized) as Record<string, unknown>;
    const sections = raw['streams'] as { stream: string; frames: Record<string, unknown>[] }[];
    for (const section of sections) {
      for (const frame of section.frames) frame['arrival'] = null;
    }
    return raw;
  }

  it('throws rather than concatenating the sections as stored', () => {
    const log = interleavedRun(twoStreamPlan('arrival')).toLog();
    const stripped = stripArrivals(serializeLog(log));
    expect(() => parseLog(stripped)).not.toThrow();
    expect(() => mergeTranscript(parseLog(stripped))).toThrowError(StreamInterleaveError);
  });

  it('names the reason and the way out', () => {
    const log = interleavedRun(twoStreamPlan('arrival')).toLog();
    const stripped = parseLog(stripArrivals(serializeLog(log)));
    try {
      mergeTranscript(stripped);
      expect.unreachable('the merge should have refused');
    } catch (error) {
      expect(error).toBeInstanceOf(StreamInterleaveError);
      expect((error as StreamInterleaveError).code).toBe('ARRIVAL_MISSING');
      expect((error as Error).message).toMatch(/priority policy/);
    }
  });

  it('still renders that log under the priority policy', () => {
    const log = interleavedRun(twoStreamPlan('arrival')).toLog();
    const stripped = parseLog(stripArrivals(serializeLog(log)));
    expect(mergeTranscript(stripped, { tiebreak: 'priority' }).text).toBe('ACBD');
  });

  it('refuses to compare policies on a log with no arrival evidence', () => {
    const log = interleavedRun(twoStreamPlan('arrival')).toLog();
    const stripped = parseLog(stripArrivals(serializeLog(log)));
    expect(() => comparePolicies(stripped)).toThrow(/records no admission ordinals/);
  });

  it('refuses arrival ordering for a single frame that lost its ordinal', () => {
    const plan = twoStreamPlan('arrival');
    expect(() =>
      orderKeyFor(plan, { stream: 'planner', seq: 0, round: 0, arrival: null, text: 'A' }, 'arrival'),
    ).toThrow(/not recoverable from a log grouped per stream/);
  });
});

describe('priority ordering is refused when the plan does not rank the streams', () => {
  it('throws at merge time on an unranked plan', () => {
    const plan = declarePlan({
      tiebreak: 'arrival',
      streams: [{ id: 'planner' }, { id: 'searcher' }],
    });
    const log = interleavedRun(plan).toLog();
    expect(() => mergeTranscript(log, { tiebreak: 'priority' })).toThrow(
      /declares no\s+priorities/,
    );
  });

  it('still renders that log under the arrival policy', () => {
    const plan = declarePlan({
      tiebreak: 'arrival',
      streams: [{ id: 'planner' }, { id: 'searcher' }],
    });
    expect(mergeTranscript(interleavedRun(plan).toLog()).text).toBe('ABCD');
  });

  it('refuses to compare policies on an unranked plan', () => {
    const plan = declarePlan({
      tiebreak: 'arrival',
      streams: [{ id: 'planner' }, { id: 'searcher' }],
    });
    expect(() => comparePolicies(interleavedRun(plan).toLog())).toThrow(/declares no/);
  });
});

describe('merge points are barriers under both policies', () => {
  it('keeps a late frame from a high priority stream behind the barrier', () => {
    const recorder = createRecorder(twoStreamPlan('priority'));
    recorder.admit('searcher', 'B');
    recorder.mergePoint('after-search');
    recorder.admit('planner', 'A');
    expect(mergeTranscript(recorder.toLog()).text).toBe('BA');
  });

  it('orders within a round by priority and across rounds by the barrier', () => {
    const recorder = createRecorder(twoStreamPlan('priority'));
    recorder.admit('searcher', 'B');
    recorder.admit('planner', 'A');
    recorder.mergePoint('one');
    recorder.admit('searcher', 'D');
    recorder.admit('planner', 'C');
    expect(mergeTranscript(recorder.toLog()).text).toBe('ABCD');
  });

  it('does the same under the arrival policy', () => {
    const recorder = createRecorder(twoStreamPlan('arrival'));
    recorder.admit('searcher', 'B');
    recorder.admit('planner', 'A');
    recorder.mergePoint('one');
    recorder.admit('searcher', 'D');
    recorder.admit('planner', 'C');
    expect(mergeTranscript(recorder.toLog()).text).toBe('BADC');
  });

  it('survives a merge point crossed before any frame', () => {
    const recorder = createRecorder(twoStreamPlan('arrival'));
    recorder.mergePoint('warmup');
    recorder.admit('planner', 'A');
    const transcript = mergeTranscript(recorder.toLog());
    expect(transcript.text).toBe('A');
    expect(transcript.frames[0]?.round).toBe(1);
  });

  it('replays a run with several barriers identically', () => {
    const recorder = createRecorder(twoStreamPlan('arrival'));
    recorder.admit('planner', 'A');
    recorder.mergePoint('one');
    recorder.admit('searcher', 'B');
    recorder.mergePoint('two');
    recorder.admit('planner', 'C');
    recorder.admit('searcher', 'D');
    const live = mergeTranscript(recorder.toLog());
    expect(replayTranscript(serializeLog(recorder.toLog())).frames).toEqual(live.frames);
  });
});

describe('order keys', () => {
  it('are fixed width so string comparison matches numeric comparison', () => {
    const plan = twoStreamPlan('arrival');
    const low = orderKeyFor(
      plan,
      { stream: 'planner', seq: 0, round: 0, arrival: 9, text: '' },
      'arrival',
    );
    const high = orderKeyFor(
      plan,
      { stream: 'planner', seq: 1, round: 0, arrival: 10, text: '' },
      'arrival',
    );
    expect(low < high).toBe(true);
  });

  it('never compare across policies', () => {
    const plan = twoStreamPlan('arrival');
    const frame = { stream: 'planner', seq: 0, round: 0, arrival: 0, text: '' };
    expect(orderKeyFor(plan, frame, 'arrival').startsWith('A')).toBe(true);
    expect(orderKeyFor(plan, frame, 'priority').startsWith('P')).toBe(true);
  });

  it('refuse a stream the plan does not declare', () => {
    const plan = twoStreamPlan('priority');
    expect(() =>
      orderKeyFor(plan, { stream: 'ghost', seq: 0, round: 0, arrival: 0, text: '' }, 'priority'),
    ).toThrow(/does not\s+declare/);
  });
});

describe('degenerate runs', () => {
  it('merges a run with no frames at all', () => {
    const transcript = mergeTranscript(createRecorder(twoStreamPlan('arrival')).toLog());
    expect(transcript.text).toBe('');
    expect(transcript.frames).toEqual([]);
    expect(transcript.orderDigest).toHaveLength(32);
  });

  it('replays an empty run identically', () => {
    const recorder = createRecorder(twoStreamPlan('arrival'));
    const live = mergeTranscript(recorder.toLog());
    expect(replayTranscript(serializeLog(recorder.toLog())).orderDigest).toBe(live.orderDigest);
  });

  it('keeps empty frames in the order without giving them characters', () => {
    const recorder = createRecorder(twoStreamPlan('arrival'));
    recorder.admit('planner', '');
    recorder.admit('searcher', 'B');
    const transcript = mergeTranscript(recorder.toLog());
    expect(transcript.frames).toHaveLength(2);
    expect(transcript.text).toBe('B');
    expect(transcript.frames[0]?.start).toBe(0);
    expect(transcript.frames[0]?.end).toBe(0);
  });

  it('merges a run with one stream that never emits', () => {
    const recorder = createRecorder(twoStreamPlan('arrival'));
    recorder.admit('planner', 'A');
    const log = recorder.toLog();
    expect(log.streams).toHaveLength(2);
    expect(log.streams[1]?.frames).toEqual([]);
    expect(mergeTranscript(log).text).toBe('A');
  });
});
