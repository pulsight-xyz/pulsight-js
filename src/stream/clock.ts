const clockSamples = 16;

/**
 * The server clock's offset from this host's `Date.now()`: the server's time is the local time
 * plus `offsetMs`, within `uncertaintyMs`, as measured at `measuredAt` (local epoch milliseconds).
 */
export interface ClockOffset {
  offsetMs: number;
  uncertaintyMs: number;
  measuredAt: number;
}

export function offsetSample(t0: number, t3: number, recvUs: number, sendUs: number): ClockOffset {
  const t0Us = Math.round(t0 * 1000);
  const t3Us = Math.round(t3 * 1000);
  const rttUs = Math.max(0, t3Us - t0Us - (sendUs - recvUs));
  const offsetUs = Math.trunc((recvUs - t0Us + (sendUs - t3Us)) / 2);
  return { offsetMs: offsetUs / 1000, uncertaintyMs: rttUs / 2 / 1000, measuredAt: t3 };
}

export class ClockEstimator {
  #samples: ClockOffset[] = [];

  add(sample: ClockOffset): void {
    this.#samples.push(sample);
    if (this.#samples.length > clockSamples) this.#samples.splice(0, this.#samples.length - clockSamples);
  }

  best(): ClockOffset | null {
    let best: ClockOffset | null = null;
    for (const sample of this.#samples) {
      if (best === null || sample.uncertaintyMs <= best.uncertaintyMs) best = sample;
    }
    return best === null ? null : { ...best };
  }
}

export function abortable(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason);
      return;
    }
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

export class Limiter {
  readonly #rate: number;
  #tokens: number;
  #last: number | null = null;

  constructor(perSecond: number) {
    this.#rate = perSecond > 0 ? perSecond : 20;
    this.#tokens = this.#rate;
  }

  async wait(signal?: AbortSignal): Promise<void> {
    const now = performance.now();
    if (this.#last !== null) this.#tokens = Math.min(this.#rate, this.#tokens + ((now - this.#last) / 1000) * this.#rate);
    this.#last = now;
    this.#tokens--;
    if (this.#tokens >= 0) return;
    try {
      await abortable((-this.#tokens / this.#rate) * 1000, signal);
    } catch (err) {
      this.#tokens++;
      throw err;
    }
  }
}
