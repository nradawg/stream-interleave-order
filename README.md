# stream-interleave-order

Merge concurrent delta streams into one transcript that comes out identical when the run is replayed from its log.

```ts
import {
  declarePlan,
  createRecorder,
  serializeLog,
  mergeTranscript,
  replayTranscript,
} from 'stream-interleave-order';

const plan = declarePlan({
  tiebreak: 'arrival',                 // required: 'arrival' or 'priority', no default
  streams: [
    { id: 'planner', priority: 0 },
    { id: 'searcher', priority: 1 },
  ],
});

const recorder = createRecorder(plan);
recorder.admit('planner', 'I will check ');
recorder.admit('searcher', 'three sources. ');
recorder.admit('planner', 'Two agree.');
recorder.mergePoint('after-fanout');   // a barrier: nothing crosses it, under either policy
recorder.admit('searcher', ' The third is stale.');

const live = mergeTranscript(recorder.toLog());
const onDisk = serializeLog(recorder.toLog());

const replayed = replayTranscript(onDisk);
replayed.orderDigest === live.orderDigest;   // true, and that is the entire point
replayed.text === live.text;                 // true
```

Zero runtime dependencies. Node builtins only.

## The obvious merge disagrees with itself

Append each delta as it arrives, stamp it with `Date.now()`, stable sort at the end. Four lines, and it reproduces the live transcript every time you test it live.

Then you replay from the log.

A burst of deltas from four parallel subagents all land inside the same millisecond, so every comparison in that sort is a tie. A stable sort resolves ties by input order, which means the transcript is really ordered by the order rows were pushed into the array. Live, that is arrival order. On replay it is the order the log hands them over, and a log is written grouped per stream, because each producer flushes its own frames:

```
live rows:      planner "A", searcher "B", planner "C", searcher "D"   ->  "ABCD"
log as written: planner "A", planner "C", searcher "B", searcher "D"   ->  "ACBD"
```

Same run, same bytes of content, same total length. Nothing errors. What happens instead:

- **The prompt cache prefix collapses.** The shared prefix between the live transcript and the replayed one is one frame long, so the next call re-reads everything after it.
- **An eval diff reports a change nobody made.** The transcript changed, the code did not.
- **A rendered transcript attributes a sentence to the wrong agent**, because the speaker labels are placed by frame boundaries and the boundaries moved.

Raising the clock resolution does not fix it. Nanosecond timestamps make ties rarer, not absent, and the merge is still resolving whatever ties remain by insertion order. The fix is to stop having ties.

## What replaces the clock

Two fields, and both of them are persisted.

**A per stream sequence number.** Dense from zero, assigned by the recorder rather than trusted from the producer. A frame that arrives claiming sequence 5 when 4 was expected is a dropped frame, and it is refused right there instead of becoming a transcript that is quietly missing a sentence.

**One ordering field that both paths read the same way.** Under the arrival policy that field is a global admission ordinal, stamped when the live merger accepted the frame. It is monotone by construction, so there is nothing to tie. Critically it is written into the log, because arrival order cannot be recovered from a per stream grouping: the grouping is the thing that destroyed it.

Every frame then gets an order key built only from persisted fields, keys are unique, and the sort compares keys. Input order never reaches the comparison. The test suite proves this by reversing the section order in the serialized log and by handing the log builder its frames backwards, and asserting the digest does not move.

## Arrival or priority: the decision this module refuses to make for you

At a merge point, two concurrent frames need an order, and there are two defensible answers.

**Causal arrival** reproduces what a human watching the live run saw. It is the honest record of the run. It also means a slow stream lands wherever it lands, so a retry that changes timing changes the transcript.

**Declared priority** orders by the rank the operator gave each stream. Every planner frame in a round comes before every searcher frame in that round. It is stable across retries and it is computable from any log, including logs written before admission ordinals existed. It does not reproduce the live interleave, and a reader who assumes it does will misread who spoke first.

`declarePlan` requires `tiebreak` explicitly. There is no default, because a default would hide the choice inside a library and the two answers produce different transcripts. You can also ask what the choice costs on a specific log:

```ts
import { comparePolicies } from 'stream-interleave-order';

comparePolicies(log);
// null when the two renders agree, otherwise the first position where they differ:
// { index: 1, left: <searcher frame 0>, right: <planner frame 1>, note: '...' }
```

On a run with no real concurrency the policies agree and this returns `null`, which is the honest answer to whether the decision matters here.

## Merge points are barriers, not markers

`recorder.mergePoint('after-fanout')` closes a round and opens the next one. Nothing admitted after a barrier can sort before anything admitted before it, under either policy. That is what keeps the arrival versus priority question local: it is a question about frames that were genuinely concurrent, not a question about the whole run.

It also makes the log checkable. Admission ordinals are handed out in order, so every ordinal in round two is above every ordinal in round one. When they overlap, the log was stitched together from two runs, and `validateLog` says so instead of merging them into something plausible.

## The module refuses rather than guesses

Asking for arrival ordering from a log that has no admission ordinals is the case worth being loud about, because the sloppy fallback is so tempting: sort the sections as they are stored, get a transcript that looks fine, and ship a run in which each agent speaks in full, one after another, which is a conversation nobody had.

```ts
mergeTranscript(logWithoutArrivals);
// StreamInterleaveError [ARRIVAL_MISSING]: The arrival policy was requested but this log
// records no admission ordinals, so the live interleave is not in the file. Sorting the
// sections as they are stored would emit each stream in full, one after another, which is
// a transcript nobody ever saw. Record the run with this module's recorder, or render
// under the priority policy, which is computable from what this log does carry.
```

Other refusals, each with a code on the error:

| Situation | Code |
| --- | --- |
| Two streams declared with the same priority, so declaration order would decide | `PLAN_INVALID` |
| Some streams ranked and some not, leaving no total order | `PLAN_INVALID` |
| A frame from a stream the plan never declared | `STREAM_UNKNOWN` |
| A sequence gap or a repeat inside one stream | `SEQUENCE_BROKEN` |
| Two frames sharing an admission ordinal, or ordinals that regress inside a stream | `ARRIVAL_CORRUPT` |
| Half the frames carrying an ordinal and half not | `ARRIVAL_CORRUPT` |
| Rounds whose ordinal ranges overlap across a barrier | `ARRIVAL_CORRUPT` |
| Priority ordering requested from a plan with no priorities | `ORDER_UNDEFINED` |
| A repeated merge point label, which makes an order explanation ambiguous | `MERGE_POINT_INVALID` |

`validateLog` runs on every log, whether it came off disk or was built in memory, because a hand assembled log is the input most likely to be subtly wrong and a merge on a wrong log does not fail, it lies.

## Reading the result

```ts
import { attribute, attributionRuns, explainOrder, stablePrefix } from 'stream-interleave-order';

attribute(transcript, 15).stream;        // who wrote the character at offset 15
attributionRuns(transcript);             // contiguous spans, one stream each, for rendering
explainOrder(transcript, 0, 1);          // { reason: 'arrival' | 'priority' | 'merge-point' | 'sequence', detail }
stablePrefix(before, after);             // { frames, chars, diverged }: the surviving cache prefix
```

`transcript.orderDigest` hashes the interleave alone and `transcript.textDigest` hashes the rendered text alone, so an eval can tell "the merge changed" apart from "the content changed" instead of reporting that something changed.

## Feeding it real provider streams

The recorder takes `(stream, text)`. A real run gives you provider events. The adapter reads three shapes and derives the stream id from the provider's own index fields:

| Provider event | Stream id |
| --- | --- |
| Anthropic Messages `content_block_delta` (`text_delta`, `input_json_delta`, `thinking_delta`) | `block:<index>` |
| OpenAI Chat Completions chunk, `choices[].delta.content` | `choice:<index>` |
| OpenAI Chat Completions chunk, `choices[].delta.tool_calls[].function.arguments` | `choice:<index>:tool:<tool index>` |
| OpenAI Responses `response.output_text.delta` | `output:<output_index>:content:<content_index>` |
| OpenAI Responses `response.function_call_arguments.delta` | `output:<output_index>:arguments` |

```ts
import { readFileSync } from 'node:fs';
import { parseProviderCapture, recordProviderEvents, mergeTranscript } from 'stream-interleave-order';

const events = parseProviderCapture(readFileSync('run.jsonl', 'utf8'));  // JSONL or raw SSE text
const { recorder, admitted, ignored } = recordProviderEvents(events, { tiebreak: 'arrival' });
mergeTranscript(recorder.toLog()).text;
```

For several model calls running at once, declare the plan yourself and give each call a prefix:

```ts
admitProviderEvents(recorder, plannerEvents, { prefix: 'planner/' });   // planner/block:0, ...
```

`providerDeltas(event)` is the single event form, for admitting live as events arrive. `providerStreams(events)` lists the stream ids in a capture so a plan can be declared from it.

Events with no text (starts, stops, pings, usage) and shapes that are not recognized produce no delta and are counted in `ignored`. Tool call names and ids are not part of the text, only the argument fragments are. OpenAI Responses `sequence_number` is checked: a capture where it goes backwards or repeats is refused with `SEQUENCE_BROKEN`, gaps are allowed.

## Known limitations

**Nothing here recovers a run that was not recorded.** If your existing logs have no admission ordinals, the arrival interleave is gone, and this module will tell you that rather than approximate it. What it can do with those logs is render them under the priority policy, deterministically.

**A merge point is a call you make, not something inferred.** The recorder cannot know that a fan out finished. If you never call `mergePoint`, the whole run is one round and every frame is concurrent with every other, which is correct but coarse.

**Frames are not reordered within a stream, ever, and out of order delivery is refused rather than buffered.** A multiplexed transport that hands you sequence 3 before sequence 2 will get a `SEQUENCE_BROKEN` error. Buffer and reorder per stream before admitting, because a recorder that resequenced internally would have to stamp an admission ordinal that no longer means when the text became visible.

**Text is concatenated with no separator.** Speaker labels, newlines, and markup are the caller's job, and they belong outside the frames so that attribution offsets keep pointing at content the model actually produced.

**Order keys use twelve digit fields.** A single run past a trillion frames, rounds, or streams is refused rather than silently wrapping into a smaller key.

**The plan is compared by digest, not merged.** Replaying a log under a plan that declares different priorities is possible by passing `tiebreak` explicitly at merge time, but there is no facility for adding a stream to a plan and re-rendering an old log against it.

## Test

```bash
npm install
npm test   # 150 tests: live versus replay determinism, log corruption, policy divergence, attribution
```

The suite includes the naive implementation described above and asserts that it produces two different transcripts from one run, next to the assertion that this module produces one.

## License

MIT
