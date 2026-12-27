// Simulated processing of one message. "io" waits on the API, so its duration comes from the
// API's LATENCY_MS. "cpu" blocks the event loop for workMs.
export async function doWork({ workMode, workMs, apiUrl, timeoutMs = 5000 }, fetchImpl = fetch) {
  if (workMode === 'cpu') {
    const until = performance.now() + workMs;
    while (performance.now() < until);
    return;
  }

  let response;
  try {
    response = await fetchImpl(apiUrl, { signal: AbortSignal.timeout(timeoutMs) });
    if (response.ok) await response.arrayBuffer(); // reading the body lets the connection be reused
  } catch (error) {
    // fetch reports network failures as TypeError, which kafkajs treats as a bug: it stops the
    // consumer instead of retrying. A plain Error is retried.
    throw new Error(`API call failed: ${error.cause?.code ?? error.message}`, { cause: error });
  }
  if (!response.ok) throw new Error(`API answered ${response.status}`);
}
