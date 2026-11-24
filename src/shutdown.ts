export function onShutdown(stop: () => void) {
  let stopping = false;
  const handler = () => {
    if (stopping) return;
    stopping = true;
    setTimeout(() => {
      console.error("Shutdown deadline exceeded; uncommitted work will be retried");
      process.exit(1);
    }, 9_000).unref();
    stop();
  };
  process.on("SIGINT", handler);
  process.on("SIGTERM", handler);
}
