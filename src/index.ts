type SourceIterator<TValue> =
  | AsyncIterator<TValue, void, undefined>
  | Iterator<TValue, void, undefined>;

type Signal = {
  readonly promise: Promise<void>;
  readonly resolve: () => void;
};

type Failure = {
  readonly reason: unknown;
};

function createSignal(): Signal {
  let resolve!: () => void;
  const promise = new Promise<void>((resolvePromise) => {
    resolve = resolvePromise;
  });
  return { promise, resolve };
}

function getSourceIterator<TValue>(
  values: AsyncIterable<TValue> | Iterable<TValue>,
): SourceIterator<TValue> {
  const asyncIterator = (values as AsyncIterable<TValue>)[Symbol.asyncIterator];

  return asyncIterator === undefined
    ? (values as Iterable<TValue>)[Symbol.iterator]()
    : asyncIterator.call(values);
}

function ignoreCleanupError(): void {}

async function* passThrough<TValue>(
  values: AsyncIterable<TValue> | Iterable<TValue>,
): AsyncGenerator<TValue, void, undefined> {
  for await (const value of values) {
    yield value;
  }
}

async function* createBufferedIterable<TValue>(
  values: AsyncIterable<TValue> | Iterable<TValue>,
  capacity: number,
): AsyncGenerator<TValue, void, undefined> {
  const iterator = getSourceIterator(values);
  const queue: TValue[] = [];
  let valueSignal = createSignal();
  let spaceSignal = createSignal();
  let sourceDone = false;
  let cancelled = false;
  let failure: Failure | undefined;

  const notifyValue = (): void => {
    const signal = valueSignal;
    valueSignal = createSignal();
    signal.resolve();
  };
  const notifySpace = (): void => {
    const signal = spaceSignal;
    spaceSignal = createSignal();
    signal.resolve();
  };

  const producer = async (): Promise<void> => {
    try {
      // oxlint-disable-next-line no-unmodified-loop-condition -- consumer cancellation is external
      while (!cancelled) {
        // oxlint-disable-next-line no-unmodified-loop-condition -- consumer cancellation is external
        while (queue.length >= capacity && !cancelled) {
          // oxlint-disable-next-line no-await-in-loop -- wait for downstream buffer space
          await spaceSignal.promise;
        }
        if (cancelled) {
          return;
        }

        // oxlint-disable-next-line no-await-in-loop -- source pulls are sequential
        const result = await iterator.next();
        if (result.done) {
          sourceDone = true;
          notifyValue();
          return;
        }

        queue.push(result.value);
        notifyValue();
      }
    } catch (error) {
      if (!cancelled) {
        failure = { reason: error };
        notifyValue();
      }
    }
  };

  void producer();

  try {
    while (true) {
      if (queue.length > 0) {
        const value = queue.shift() as TValue;
        notifySpace();
        yield value;
        continue;
      }

      if (failure !== undefined) {
        throw failure.reason;
      }
      if (sourceDone) {
        return;
      }

      // oxlint-disable-next-line no-await-in-loop -- wait for the producer's next state change
      await valueSignal.promise;
    }
  } finally {
    cancelled = true;
    notifySpace();
    const cleanup = iterator.return?.();
    if (cleanup !== undefined) {
      void Promise.resolve(cleanup).catch(ignoreCleanupError);
    }
  }
}

/**
 * Prefetches at most `capacity` values ahead of the consumer.
 *
 * A zero capacity preserves the source's original pull behavior.
 */
export function bufferAsyncIterable<TValue>(
  values: AsyncIterable<TValue> | Iterable<TValue>,
  capacity: number,
): AsyncGenerator<TValue, void, undefined> {
  if (!Number.isInteger(capacity) || capacity < 0) {
    throw new RangeError("capacity must be a non-negative integer");
  }

  return capacity === 0
    ? passThrough(values)
    : createBufferedIterable(values, capacity);
}
