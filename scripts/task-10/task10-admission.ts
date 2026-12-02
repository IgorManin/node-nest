import assert from "node:assert/strict";
import { AdmissionGate } from "../../src/http/admission.ts";
const gate = new AdmissionGate(1, 2, 50),
  release = await gate.acquire();
const abort = new AbortController(),
  cancelled = gate.acquire(abort.signal);
const next = gate.acquire();
await assert.rejects(gate.acquire(), /queue full/);
abort.abort();
await assert.rejects(cancelled, /disconnected/);
assert.equal(gate.stats().queued, 1);
release();
release();
const done = await next;
assert.equal(gate.stats().active, 1);
done();
assert.equal(gate.stats().active, 0);
const held = await gate.acquire();
await assert.rejects(gate.acquire(), /deadline/);
held();
assert.equal(gate.stats().queued, 0);
console.log(
  "PASS bounded FIFO, full rejection, abort, timeout and idempotent release; rejected work never admitted.",
);
