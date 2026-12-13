/**
 * stream-interleave-order
 *
 * Merge concurrent delta streams into one transcript that is identical when the run is
 * replayed from its log.
 *
 * The rule the whole module follows: the total order is a function of fields persisted
 * in the log, and of nothing else. Not the order frames reached the sort, not the order
 * sections sit in the file, not a clock read at merge time. Each frame carries its own
 * per stream sequence number and one ordering field that both the live path and the
 * replay path read the same way, and the merge refuses whenever that field is missing
 * instead of falling back to something that looks like an order.
 *
 * ```ts
 * import { declarePlan, createRecorder, serializeLog, replayTranscript, mergeTranscript } from 'stream-interleave-order';
 *
 * const plan = declarePlan({
 *   tiebreak: 'arrival',
 *   streams: [{ id: 'planner', priority: 0 }, { id: 'searcher', priority: 1 }],
 * });
 *
 * const recorder = createRecorder(plan);
 * recorder.admit('planner', 'Checking both sources. ');
 * recorder.admit('searcher', 'Found 3 matches. ');
 * recorder.mergePoint('after-fanout');
 * recorder.admit('planner', 'Two of them are current.');
 *
 * const live = mergeTranscript(recorder.toLog());
 * const replayed = replayTranscript(serializeLog(recorder.toLog()));
 * live.orderDigest === replayed.orderDigest;   // true, and that is the point
 * ```
 */

export {
  StreamInterleaveError,
  type StreamInterleaveErrorCode,
} from './errors.js';

export {
  assertStreamId,
  canonicalDigest,
  declarePlan,
  planHasPriorities,
  planStream,
  streamIds,
  type MergePlan,
  type PlanOptions,
  type ResolvedStream,
  type StreamDeclaration,
  type TiebreakPolicy,
} from './plan.js';

export {
  LOG_VERSION,
  assertMergePointLabel,
  buildLog,
  logFrames,
  logHasArrivals,
  parseLog,
  roundCount,
  serializeLog,
  validateLog,
  type LoggedFrame,
  type MergeLog,
  type RecordedFrame,
  type StreamSection,
} from './log.js';

export {
  TranscriptRecorder,
  createRecorder,
  type AdmitOptions,
} from './record.js';

export {
  attribute,
  attributionRuns,
  comparePolicies,
  diffOrder,
  explainOrder,
  mergeTranscript,
  orderKeyFor,
  replayTranscript,
  stablePrefix,
  type AttributionRun,
  type MergeOptions,
  type OrderDiff,
  type OrderExplanation,
  type OrderReason,
  type PlacedFrame,
  type PrefixReport,
  type Transcript,
} from './merge.js';

export {
  admitProviderEvents,
  parseProviderCapture,
  providerDeltas,
  providerStreams,
  recordProviderEvents,
  type ProviderDelta,
  type ProviderDeltaKind,
  type ProviderOptions,
  type ProviderRecordReport,
} from './providers.js';
