import { describe, expect, it } from 'vitest';
import {
  createRecorder,
  declarePlan,
  planHasPriorities,
  planStream,
  streamIds,
  StreamInterleaveError,
  type PlanOptions,
} from '../src/index.js';

function badPlan(options: unknown): () => unknown {
  return () => declarePlan(options as PlanOptions);
}

describe('declarePlan refuses plans that would make the merge guess', () => {
  it('requires an explicit tiebreak', () => {
    expect(badPlan({ streams: [{ id: 'a' }] })).toThrow(/no default/);
  });

  it('rejects a tiebreak it does not implement', () => {
    expect(badPlan({ streams: [{ id: 'a' }], tiebreak: 'wallclock' })).toThrow(
      /not a policy this module implements/,
    );
  });

  it('rejects an empty stream list', () => {
    expect(badPlan({ streams: [], tiebreak: 'arrival' })).toThrow(/non empty/);
  });

  it('rejects a non array stream list', () => {
    expect(badPlan({ streams: 'planner', tiebreak: 'arrival' })).toThrow(/non empty/);
  });

  it('rejects a bare string where a declaration belongs', () => {
    expect(badPlan({ streams: ['planner'], tiebreak: 'arrival' })).toThrow(/must be an object/);
  });

  it('rejects a duplicate stream id', () => {
    expect(
      badPlan({ streams: [{ id: 'a' }, { id: 'a' }], tiebreak: 'arrival' }),
    ).toThrow(/more than once/);
  });

  it('rejects a duplicate priority, because declaration order is not a tiebreak', () => {
    expect(
      badPlan({
        streams: [
          { id: 'a', priority: 1 },
          { id: 'b', priority: 1 },
        ],
        tiebreak: 'priority',
      }),
    ).toThrow(/distinct priorities/);
  });

  it('rejects a plan where only some streams are ranked', () => {
    expect(
      badPlan({ streams: [{ id: 'a', priority: 0 }, { id: 'b' }], tiebreak: 'arrival' }),
    ).toThrow(/on every\s+stream or on none/);
  });

  it('rejects the priority policy on an unranked plan', () => {
    expect(badPlan({ streams: [{ id: 'a' }, { id: 'b' }], tiebreak: 'priority' })).toThrow(
      /no stream declares a priority/,
    );
  });

  it('rejects a fractional priority', () => {
    expect(
      badPlan({ streams: [{ id: 'a', priority: 1.5 }], tiebreak: 'priority' }),
    ).toThrow(/not a\s+safe integer/);
  });

  it('rejects a priority past the safe integer range', () => {
    expect(
      badPlan({ streams: [{ id: 'a', priority: 2 ** 60 }], tiebreak: 'priority' }),
    ).toThrow(/safe integer/);
  });

  it('rejects an empty stream id', () => {
    expect(badPlan({ streams: [{ id: '' }], tiebreak: 'arrival' })).toThrow(/empty string/);
  });

  it('rejects a non string stream id', () => {
    expect(badPlan({ streams: [{ id: 7 }], tiebreak: 'arrival' })).toThrow(/must be a string/);
  });

  it('rejects a stream id carrying a newline', () => {
    expect(badPlan({ streams: [{ id: 'a\nb' }], tiebreak: 'arrival' })).toThrow(
      /control character U\+000A/,
    );
  });

  it('rejects a stream id that is only different by padding', () => {
    expect(badPlan({ streams: [{ id: ' planner' }], tiebreak: 'arrival' })).toThrow(
      /leading or trailing whitespace/,
    );
  });

  it('rejects an over long stream id', () => {
    expect(badPlan({ streams: [{ id: 'x'.repeat(200) }], tiebreak: 'arrival' })).toThrow(
      /over the limit/,
    );
  });

  it('tags every plan failure with the PLAN_INVALID code', () => {
    try {
      declarePlan({ streams: [], tiebreak: 'arrival' });
      expect.unreachable('the plan should have been refused');
    } catch (error) {
      expect((error as StreamInterleaveError).code).toBe('PLAN_INVALID');
    }
  });
});

describe('declarePlan resolves ranks and digests', () => {
  it('ranks by priority, not by declaration order', () => {
    const plan = declarePlan({
      tiebreak: 'priority',
      streams: [
        { id: 'late', priority: 10 },
        { id: 'early', priority: -5 },
      ],
    });
    expect(planStream(plan, 'early')?.rank).toBe(0);
    expect(planStream(plan, 'late')?.rank).toBe(1);
  });

  it('lists streams in identifier order regardless of declaration order', () => {
    const plan = declarePlan({
      tiebreak: 'priority',
      streams: [
        { id: 'zeta', priority: 0 },
        { id: 'alpha', priority: 1 },
      ],
    });
    expect(streamIds(plan)).toEqual(['alpha', 'zeta']);
  });

  it('gives the same digest to two plans written in different orders', () => {
    const first = declarePlan({
      tiebreak: 'priority',
      streams: [
        { id: 'a', priority: 0 },
        { id: 'b', priority: 1 },
      ],
    });
    const second = declarePlan({
      tiebreak: 'priority',
      streams: [
        { id: 'b', priority: 1 },
        { id: 'a', priority: 0 },
      ],
    });
    expect(second.digest).toBe(first.digest);
  });

  it('gives different digests when the policy differs', () => {
    const streams = [
      { id: 'a', priority: 0 },
      { id: 'b', priority: 1 },
    ];
    expect(declarePlan({ tiebreak: 'arrival', streams }).digest).not.toBe(
      declarePlan({ tiebreak: 'priority', streams }).digest,
    );
  });

  it('gives different digests when the priorities are swapped', () => {
    const first = declarePlan({
      tiebreak: 'priority',
      streams: [
        { id: 'a', priority: 0 },
        { id: 'b', priority: 1 },
      ],
    });
    const second = declarePlan({
      tiebreak: 'priority',
      streams: [
        { id: 'a', priority: 1 },
        { id: 'b', priority: 0 },
      ],
    });
    expect(second.digest).not.toBe(first.digest);
  });

  it('reports whether the plan is ranked at all', () => {
    expect(
      planHasPriorities(declarePlan({ tiebreak: 'arrival', streams: [{ id: 'a' }] })),
    ).toBe(false);
    expect(
      planHasPriorities(
        declarePlan({ tiebreak: 'arrival', streams: [{ id: 'a', priority: 0 }] }),
      ),
    ).toBe(true);
  });

  it('returns undefined for a stream the plan does not declare', () => {
    const plan = declarePlan({ tiebreak: 'arrival', streams: [{ id: 'a' }] });
    expect(planStream(plan, 'b')).toBeUndefined();
  });
});

describe('the recorder refuses input it cannot place', () => {
  const plan = declarePlan({
    tiebreak: 'arrival',
    streams: [
      { id: 'planner', priority: 0 },
      { id: 'searcher', priority: 1 },
    ],
  });

  it('rejects a frame from an undeclared stream and names the declared ones', () => {
    const recorder = createRecorder(plan);
    try {
      recorder.admit('ghost', 'text');
      expect.unreachable('the recorder should have refused');
    } catch (error) {
      expect((error as StreamInterleaveError).code).toBe('STREAM_UNKNOWN');
      expect((error as Error).message).toMatch(/"planner" and "searcher"/);
    }
  });

  it('rejects a frame whose text is not text', () => {
    const recorder = createRecorder(plan);
    expect(() => recorder.admit('planner', { chunk: 'A' } as unknown as string)).toThrow(
      /a frame carries text/,
    );
  });

  it('rejects a sequence number that skips ahead', () => {
    const recorder = createRecorder(plan);
    recorder.admit('planner', 'A');
    try {
      recorder.admit('planner', 'C', { seq: 2 });
      expect.unreachable('the recorder should have refused');
    } catch (error) {
      expect((error as StreamInterleaveError).code).toBe('SEQUENCE_BROKEN');
      expect((error as Error).message).toMatch(/never arrived/);
    }
  });

  it('rejects a sequence number that repeats a position', () => {
    const recorder = createRecorder(plan);
    recorder.admit('planner', 'A');
    expect(() => recorder.admit('planner', 'A again', { seq: 0 })).toThrow(
      /already been recorded/,
    );
  });

  it('accepts a sequence number that matches the counter', () => {
    const recorder = createRecorder(plan);
    recorder.admit('planner', 'A', { seq: 0 });
    expect(recorder.admit('planner', 'B', { seq: 1 }).seq).toBe(1);
  });

  it('keeps sequence numbers per stream rather than global', () => {
    const recorder = createRecorder(plan);
    recorder.admit('planner', 'A');
    const frame = recorder.admit('searcher', 'B');
    expect(frame.seq).toBe(0);
    expect(frame.arrival).toBe(1);
  });

  it('rejects a repeated merge point label', () => {
    const recorder = createRecorder(plan);
    recorder.mergePoint('fanout');
    try {
      recorder.mergePoint('fanout');
      expect.unreachable('the recorder should have refused');
    } catch (error) {
      expect((error as StreamInterleaveError).code).toBe('MERGE_POINT_INVALID');
    }
  });

  it('rejects an empty merge point label', () => {
    expect(() => createRecorder(plan).mergePoint('')).toThrow(/non empty string label/);
  });

  it('rejects a merge point label with a control character', () => {
    expect(() => createRecorder(plan).mergePoint('a\tb')).toThrow(/control character/);
  });

  it('counts rounds from zero and advances one per merge point', () => {
    const recorder = createRecorder(plan);
    expect(recorder.round).toBe(0);
    expect(recorder.mergePoint('one')).toBe(1);
    expect(recorder.mergePoint('two')).toBe(2);
    expect(recorder.mergePoints()).toEqual(['one', 'two']);
  });

  it('exposes admitted frames in admission order', () => {
    const recorder = createRecorder(plan);
    recorder.admit('searcher', 'B');
    recorder.admit('planner', 'A');
    expect(recorder.frames().map((frame) => frame.stream)).toEqual(['searcher', 'planner']);
    expect(recorder.size).toBe(2);
  });

  it('hands out a fresh array each time so callers cannot mutate its state', () => {
    const recorder = createRecorder(plan);
    recorder.admit('planner', 'A');
    const frames = recorder.frames() as unknown as { stream: string }[];
    frames.length = 0;
    expect(recorder.frames()).toHaveLength(1);
  });
});
