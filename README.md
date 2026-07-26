# @lucid-softworks/async-iterable-buffer

Prefetch a bounded number of synchronous or asynchronous iterable values while
preserving source order and downstream backpressure.

```ts
import { bufferAsyncIterable } from "@lucid-softworks/async-iterable-buffer";

async function* events(): AsyncGenerator<string> {
  yield "connected";
  yield "message";
  yield "closed";
}

for await (const event of bufferAsyncIterable(events(), 2)) {
  console.log(event);
}
```
