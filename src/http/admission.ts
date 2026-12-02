export class AdmissionError extends Error {
  readonly code = "API_BUSY";
}
/** Bounded FIFO outside Prisma: rejected/aborted queued work has no DB effects. */
export class AdmissionGate {
  private active = 0;
  private queue: { grant: () => void; cancel: (error: Error) => void }[] = [];
  constructor(
    readonly limit = 10,
    readonly maxQueued = 1024,
    readonly waitMs = 2000,
  ) {}
  stats() {
    return {
      active: this.active,
      queued: this.queue.length,
      limit: this.limit,
      maxQueued: this.maxQueued,
      waitMs: this.waitMs,
    };
  }
  acquire(signal?: AbortSignal): Promise<() => void> {
    if (signal?.aborted)
      return Promise.reject(new AdmissionError("Client disconnected before admission"));
    if (this.active < this.limit) {
      this.active++;
      return Promise.resolve(this.release());
    }
    if (this.queue.length >= this.maxQueued)
      return Promise.reject(new AdmissionError("API queue full"));
    return new Promise((resolve, reject) => {
      const cleanup = () => {
        clearTimeout(timer);
        signal?.removeEventListener("abort", abort);
      };
      const item = {
        grant: () => {
          cleanup();
          this.active++;
          resolve(this.release());
        },
        cancel: (error: Error) => {
          cleanup();
          const i = this.queue.indexOf(item);
          if (i >= 0) this.queue.splice(i, 1);
          reject(error);
        },
      };
      const abort = () => item.cancel(new AdmissionError("Client disconnected before admission"));
      const timer = setTimeout(
        () => item.cancel(new AdmissionError("API admission deadline exceeded")),
        this.waitMs,
      );
      signal?.addEventListener("abort", abort, { once: true });
      this.queue.push(item);
    });
  }
  private release() {
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.active--;
      this.queue.shift()?.grant();
    };
  }
}
