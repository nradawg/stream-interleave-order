import { describe, expect, it } from 'vitest';
import {
  admitProviderEvents,
  createRecorder,
  declarePlan,
  mergeTranscript,
  parseProviderCapture,
  providerDeltas,
  providerStreams,
  recordProviderEvents,
  replayTranscript,
  serializeLog,
  StreamInterleaveError,
} from '../src/index.js';

const anthropicEvents = [
  { type: 'message_start', message: { id: 'msg_1', role: 'assistant', content: [] } },
  { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } },
  { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'Checking ' } },
  { type: 'ping' },
  { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'weather.' } },
  { type: 'content_block_stop', index: 0 },
  { type: 'content_block_start', index: 1, content_block: { type: 'tool_use', id: 'toolu_1', name: 'get_weather', input: {} } },
  { type: 'content_block_delta', index: 1, delta: { type: 'input_json_delta', partial_json: '{"city":' } },
  { type: 'content_block_delta', index: 1, delta: { type: 'input_json_delta', partial_json: '"Paris"}' } },
  { type: 'content_block_stop', index: 1 },
  { type: 'message_delta', delta: { stop_reason: 'tool_use' }, usage: { output_tokens: 12 } },
  { type: 'message_stop' },
];

function chatChunk(delta: unknown): unknown {
  return { id: 'chatcmpl-1', object: 'chat.completion.chunk', choices: [{ index: 0, delta, finish_reason: null }] };
}

const chatEvents = [
  chatChunk({ role: 'assistant', content: '' }),
  chatChunk({ tool_calls: [{ index: 0, id: 'call_a', type: 'function', function: { name: 'search', arguments: '' } }] }),
  chatChunk({ tool_calls: [{ index: 1, id: 'call_b', type: 'function', function: { name: 'search', arguments: '' } }] }),
  chatChunk({ tool_calls: [{ index: 0, function: { arguments: '{"q":' } }] }),
  chatChunk({ tool_calls: [{ index: 1, function: { arguments: '{"q":' } }] }),
  chatChunk({ tool_calls: [{ index: 0, function: { arguments: '"a"}' } }, { index: 1, function: { arguments: '"b"}' } }] }),
  { id: 'chatcmpl-1', object: 'chat.completion.chunk', choices: [], usage: { total_tokens: 9 } },
];

const responsesEvents = [
  { type: 'response.created', sequence_number: 0, response: { id: 'resp_1' } },
  { type: 'response.output_item.added', sequence_number: 1, output_index: 0, item: { type: 'message' } },
  { type: 'response.output_text.delta', sequence_number: 2, output_index: 0, content_index: 0, delta: 'Hi ' },
  { type: 'response.function_call_arguments.delta', sequence_number: 4, output_index: 1, delta: '{"x":1}' },
  { type: 'response.output_text.delta', sequence_number: 5, output_index: 0, content_index: 0, delta: 'there.' },
  { type: 'response.completed', sequence_number: 6, response: { id: 'resp_1' } },
];

describe('providerDeltas', () => {
  it('reads Anthropic text and tool input deltas by content block index', () => {
    expect(anthropicEvents.flatMap((event) => providerDeltas(event))).toEqual([
      { stream: 'block:0', text: 'Checking ', kind: 'text' },
      { stream: 'block:0', text: 'weather.', kind: 'text' },
      { stream: 'block:1', text: '{"city":', kind: 'tool-arguments' },
      { stream: 'block:1', text: '"Paris"}', kind: 'tool-arguments' },
    ]);
  });

  it('reads Anthropic thinking deltas and skips signature deltas', () => {
    expect(
      providerDeltas({ type: 'content_block_delta', index: 0, delta: { type: 'thinking_delta', thinking: 'hm' } }),
    ).toEqual([{ stream: 'block:0', text: 'hm', kind: 'thinking' }]);
    expect(
      providerDeltas({ type: 'content_block_delta', index: 0, delta: { type: 'signature_delta', signature: 'abc' } }),
    ).toEqual([]);
  });

  it('reads parallel OpenAI Chat tool calls, several per chunk', () => {
    const deltas = chatEvents.flatMap((event) => providerDeltas(event));
    expect(deltas.map((delta) => [delta.stream, delta.text])).toEqual([
      ['choice:0:tool:0', '{"q":'],
      ['choice:0:tool:1', '{"q":'],
      ['choice:0:tool:0', '"a"}'],
      ['choice:0:tool:1', '"b"}'],
    ]);
  });

  it('reads OpenAI Chat content and refusal', () => {
    expect(providerDeltas(chatChunk({ content: 'Hello' }))).toEqual([
      { stream: 'choice:0', text: 'Hello', kind: 'text' },
    ]);
    expect(providerDeltas(chatChunk({ refusal: 'No.' }))).toEqual([
      { stream: 'choice:0:refusal', text: 'No.', kind: 'refusal' },
    ]);
  });

  it('reads OpenAI Responses deltas and keeps sequence_number', () => {
    expect(responsesEvents.flatMap((event) => providerDeltas(event))).toEqual([
      { stream: 'output:0:content:0', text: 'Hi ', kind: 'text', sequenceNumber: 2 },
      { stream: 'output:1:arguments', text: '{"x":1}', kind: 'tool-arguments', sequenceNumber: 4 },
      { stream: 'output:0:content:0', text: 'there.', kind: 'text', sequenceNumber: 5 },
    ]);
  });

  it('applies a prefix and a kind filter', () => {
    const deltas = anthropicEvents.flatMap((event) =>
      providerDeltas(event, { prefix: 'planner/', kinds: ['text'] }),
    );
    expect(deltas.map((delta) => delta.stream)).toEqual(['planner/block:0', 'planner/block:0']);
  });

  it('returns nothing for values that are not events', () => {
    for (const value of [null, undefined, 3, 'x', [], {}, { type: 'content_block_delta' }]) {
      expect(providerDeltas(value)).toEqual([]);
    }
  });
});

describe('parseProviderCapture', () => {
  it('reads JSONL', () => {
    const text = anthropicEvents.map((event) => JSON.stringify(event)).join('\n') + '\n';
    expect(parseProviderCapture(text)).toEqual(anthropicEvents);
  });

  it('reads raw server sent event text with event lines and [DONE]', () => {
    const text =
      'event: content_block_delta\r\n' +
      `data: ${JSON.stringify(anthropicEvents[2])}\r\n\r\n` +
      ': keep-alive\n' +
      `data:${JSON.stringify(chatEvents[3])}\n\n` +
      'data: [DONE]\n';
    expect(parseProviderCapture(text)).toEqual([anthropicEvents[2], chatEvents[3]]);
  });

  it('refuses a truncated line and names it', () => {
    try {
      parseProviderCapture('{"type":"ping"}\n{"type":"content_block_del');
      expect.unreachable();
    } catch (error) {
      expect(error).toBeInstanceOf(StreamInterleaveError);
      expect((error as StreamInterleaveError).code).toBe('LOG_MALFORMED');
      expect((error as Error).message).toContain('Line 2');
    }
  });
});

describe('recording provider events', () => {
  it('lists streams in first seen order', () => {
    expect(providerStreams(chatEvents)).toEqual(['choice:0:tool:0', 'choice:0:tool:1']);
  });

  it('records a capture and replays it to the same transcript', () => {
    const { recorder, admitted, ignored, plan } = recordProviderEvents(chatEvents, { tiebreak: 'arrival' });
    expect(admitted).toBe(4);
    expect(ignored).toBe(4);
    expect(plan.streams.map((stream) => stream.id)).toEqual(['choice:0:tool:0', 'choice:0:tool:1']);
    const live = mergeTranscript(recorder.toLog());
    expect(live.text).toBe('{"q":{"q":"a"}"b"}');
    const replayed = replayTranscript(serializeLog(recorder.toLog()));
    expect(replayed.orderDigest).toBe(live.orderDigest);
    expect(replayed.text).toBe(live.text);
  });

  it('renders the same capture per stream under the priority policy', () => {
    const { recorder } = recordProviderEvents(chatEvents, { tiebreak: 'priority' });
    expect(mergeTranscript(recorder.toLog()).text).toBe('{"q":"a"}{"q":"b"}');
  });

  it('admits into an existing recorder next to hand admitted frames', () => {
    const plan = declarePlan({
      tiebreak: 'arrival',
      streams: [{ id: 'notes' }, { id: 'a/block:0' }, { id: 'a/block:1' }],
    });
    const recorder = createRecorder(plan);
    recorder.admit('notes', '[start]');
    const report = admitProviderEvents(recorder, anthropicEvents, { prefix: 'a/' });
    expect(report.admitted).toBe(4);
    expect(report.ignored).toBe(8);
    expect(mergeTranscript(recorder.toLog()).text).toBe('[start]Checking weather.{"city":"Paris"}');
  });

  it('refuses a stream the plan does not declare', () => {
    const plan = declarePlan({ tiebreak: 'arrival', streams: [{ id: 'block:0' }] });
    expect(() => admitProviderEvents(createRecorder(plan), anthropicEvents)).toThrowError(
      expect.objectContaining({ code: 'STREAM_UNKNOWN' }),
    );
  });

  it('accepts gaps in Responses sequence_number and refuses a reordered capture', () => {
    const ok = recordProviderEvents(responsesEvents, { tiebreak: 'arrival' });
    expect(mergeTranscript(ok.recorder.toLog()).text).toBe('Hi {"x":1}there.');
    const reordered = [responsesEvents[4], responsesEvents[2]];
    expect(() => recordProviderEvents(reordered, { tiebreak: 'arrival' })).toThrowError(
      expect.objectContaining({ code: 'SEQUENCE_BROKEN' }),
    );
  });

  it('refuses a capture with no deltas instead of returning an empty plan', () => {
    expect(() => recordProviderEvents([{ type: 'ping' }], { tiebreak: 'arrival' })).toThrowError(
      expect.objectContaining({ code: 'PLAN_INVALID' }),
    );
  });
});
