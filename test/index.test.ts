import { describe, expect, it, vi } from "vitest";

import { bufferAsyncIterable } from "../src/index.js";

async function* asyncValues(
  finalized?: () => void,
): AsyncGenerator<number, void, undefined> {
  try {
    yield 1;
    yield 2;
    yield 3;
  } finally {
    finalized?.();
  }
}

describe("bufferAsyncIterable", () => {
  it("prefetches no more than the requested capacity", async () => {
    const next = vi
      .fn<() => Promise<IteratorResult<number, void>>>()
      .mockResolvedValueOnce({ done: false, value: 1 })
      .mockResolvedValueOnce({ done: false, value: 2 })
      .mockResolvedValueOnce({ done: false, value: 3 })
      .mockResolvedValue({ done: true, value: undefined });
    const source: AsyncIterable<number> = {
      [Symbol.asyncIterator]: () => ({ next }),
    };
    const iterator = bufferAsyncIterable(source, 2);

    await expect(iterator.next()).resolves.toEqual({ done: false, value: 1 });
    await vi.waitFor(() => expect(next).toHaveBeenCalledTimes(3));
    await new Promise((resolve) => setTimeout(resolve, 0));
    expect(next).toHaveBeenCalledTimes(3);
    await iterator.return();
  });

  it("preserves async source order", async () => {
    const output: number[] = [];
    for await (const value of bufferAsyncIterable(asyncValues(), 2)) {
      output.push(value);
    }

    expect(output).toEqual([1, 2, 3]);
  });

  it("supports zero-capacity and synchronous sources", async () => {
    const output: number[] = [];
    for await (const value of bufferAsyncIterable([1, 2], 0)) {
      output.push(value);
    }
    expect(output).toEqual([1, 2]);

    const bufferedOutput: number[] = [];
    for await (const value of bufferAsyncIterable([3, 4], 1)) {
      bufferedOutput.push(value);
    }
    expect(bufferedOutput).toEqual([3, 4]);
  });

  it("propagates source failures after already buffered values", async () => {
    const reason = new Error("broken");
    async function* source(): AsyncGenerator<number, void, undefined> {
      yield 1;
      throw reason;
    }
    const iterator = bufferAsyncIterable(source(), 2);

    await expect(iterator.next()).resolves.toEqual({ done: false, value: 1 });
    await expect(iterator.next()).rejects.toBe(reason);
  });

  it("closes the source when the consumer stops", async () => {
    const finalized = vi.fn<() => void>();
    const iterator = bufferAsyncIterable(asyncValues(finalized), 1);

    await iterator.next();
    await iterator.return();
    await vi.waitFor(() => expect(finalized).toHaveBeenCalledOnce());
  });

  it("ignores asynchronous cleanup failures", async () => {
    const source: AsyncIterable<number> = {
      [Symbol.asyncIterator]: () => ({
        next: async () => ({ done: false, value: 1 }),
        return: async () => Promise.reject(new Error("cleanup failed")),
      }),
    };
    const iterator = bufferAsyncIterable(source, 1);

    await iterator.next();
    await expect(iterator.return()).resolves.toEqual({
      done: true,
      value: undefined,
    });
    await vi.waitFor(() => expect(true).toBe(true));
  });

  it.each([-1, 1.5, Number.NaN])("rejects invalid capacity %s", (capacity) => {
    expect(() => bufferAsyncIterable([], capacity)).toThrow(
      new RangeError("capacity must be a non-negative integer"),
    );
  });

  it("stops a producer waiting for buffer space", async () => {
    const cleanup = vi.fn<() => Promise<IteratorResult<number, void>>>(
      async () => ({ done: true, value: undefined }),
    );
    const source: AsyncIterable<number> = {
      [Symbol.asyncIterator]: () => ({
        next: vi
          .fn<() => Promise<IteratorResult<number, void>>>()
          .mockResolvedValueOnce({ done: false, value: 1 })
          .mockResolvedValueOnce({ done: false, value: 2 })
          .mockResolvedValue({ done: true, value: undefined }),
        return: cleanup,
      }),
    };
    const iterator = bufferAsyncIterable(source, 1);

    await iterator.next();
    await vi.waitFor(() => expect(cleanup).not.toHaveBeenCalled());
    await iterator.return();
    expect(cleanup).toHaveBeenCalledOnce();
  });

  it("ignores a source rejection after consumer cancellation", async () => {
    let rejectNext!: (reason: unknown) => void;
    const pendingNext = new Promise<IteratorResult<number, void>>(
      (_resolve, reject) => {
        rejectNext = reject;
      },
    );
    const next = vi
      .fn<() => Promise<IteratorResult<number, void>>>()
      .mockResolvedValueOnce({ done: false, value: 1 })
      .mockReturnValue(pendingNext);
    const cleanup = vi.fn<() => Promise<IteratorResult<number, void>>>(
      async () => ({ done: true, value: undefined }),
    );
    const source: AsyncIterable<number> = {
      [Symbol.asyncIterator]: () => ({ next, return: cleanup }),
    };
    const iterator = bufferAsyncIterable(source, 1);

    await iterator.next();
    await vi.waitFor(() => expect(next).toHaveBeenCalledTimes(2));
    await iterator.return();
    rejectNext(new Error("cancelled"));
    await vi.waitFor(() => expect(cleanup).toHaveBeenCalledOnce());
  });
});
