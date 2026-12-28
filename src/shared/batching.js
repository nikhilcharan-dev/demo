import { setTimeout as sleep } from 'node:timers/promises';

export const chunk = (items, size) =>
  Array.from({ length: Math.ceil(items.length / size) }, (_, i) => items.slice(i * size, (i + 1) * size));

/** Merges the batches of a stream until there are maxItems messages or lingerMs has passed. */
export async function* mergeBatches(stream, maxItems, lingerMs) {
  const iterator = stream[Symbol.asyncIterator]();
  const read = () => {
    const next = iterator.next();
    next.catch(() => {}); // The error is thrown where the result is awaited.
    return next;
  };
  let next = read();
  while (true) {
    const first = await next;
    if (first.done) return;
    const group = [first.value];
    let size = first.value.messages.length;
    next = read();
    const timer = new AbortController();
    const deadline = sleep(lingerMs, null, { signal: timer.signal }).catch(() => null);
    while (size < maxItems) {
      const result = await Promise.race([next, deadline]);
      if (!result || result.done) break;
      group.push(result.value);
      size += result.value.messages.length;
      next = read();
    }
    timer.abort();
    yield group;
  }
}

/**
 * Collects single items into one call of flush, at most maxItems or lingerMs at a time. If flush
 * returns a list, each caller gets the entry of its own item.
 */
export class Batcher {
  #items = [];
  #timer;

  constructor(flush, { maxItems, lingerMs }) {
    this.flush = flush;
    this.maxItems = maxItems;
    this.lingerMs = lingerMs;
  }

  add(item) {
    return new Promise((resolve, reject) => {
      this.#items.push({ item, resolve, reject });
      if (this.#items.length >= this.maxItems) this.#run();
      else this.#timer ??= setTimeout(() => this.#run(), this.lingerMs);
    });
  }

  #run() {
    clearTimeout(this.#timer);
    this.#timer = undefined;
    const batch = this.#items;
    this.#items = [];
    if (batch.length === 0) return;
    this.flush(batch.map((entry) => entry.item)).then(
      (results) => batch.forEach((entry, i) => entry.resolve(Array.isArray(results) ? results[i] : undefined)),
      (error) => batch.forEach((entry) => entry.reject(error)),
    );
  }
}
