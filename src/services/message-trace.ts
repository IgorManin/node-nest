import { performance } from "node:perf_hooks";

export type MessageTrace = {
  requestId: string;
  phase: string;
  started: number;
  phaseStarted: number;
  timings: Record<string, number>;
  messageId?: string;
  commitConfirmed?: boolean;
  commitConfirmedAt?: string;
};
export function messagePhase(trace: MessageTrace | undefined, phase: string) {
  if (!trace) return;
  const now = performance.now();
  trace.timings[trace.phase] = (trace.timings[trace.phase] ?? 0) + now - trace.phaseStarted;
  trace.phase = phase;
  trace.phaseStarted = now;
}
