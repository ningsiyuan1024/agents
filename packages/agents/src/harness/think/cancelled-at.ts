/**
 * `source`, read through a reader held here: when `signal` aborts the
 * source is cancelled and the stream handed out ends, whether or not the
 * source noticed the abort itself. A part is read from the source only
 * when the stream handed out is read. `transform` can supply a final part
 * at natural EOF before the stream closes.
 */
export function cancelledAt<T>(
  source: ReadableStream<T>,
  signal: AbortSignal,
  transform?: (read: ReadableStreamReadResult<T>) => ReadableStreamReadResult<T>
): ReadableStream<T> {
  const reader = source.getReader();
  let stop: () => void = () => {};
  return new ReadableStream<T>(
    {
      start(controller) {
        stop = () => {
          void reader.cancel(signal.reason).catch(() => {});
          try {
            controller.close();
          } catch {
            // Already closed or errored.
          }
        };
        if (signal.aborted) stop();
        else signal.addEventListener("abort", stop, { once: true });
      },
      async pull(controller) {
        try {
          const next = await reader.read();
          if (signal.aborted) return;
          const part = transform?.(next) ?? next;
          if (!part.done) controller.enqueue(part.value);
          if (next.done) {
            signal.removeEventListener("abort", stop);
            controller.close();
          }
        } catch (error) {
          signal.removeEventListener("abort", stop);
          // After the stop the stream has ended already.
          if (!signal.aborted) controller.error(error);
        }
      },
      cancel(reason) {
        signal.removeEventListener("abort", stop);
        return reader.cancel(reason);
      }
    },
    // Nothing is read from the source ahead of whoever reads this stream.
    { highWaterMark: 0 }
  );
}
