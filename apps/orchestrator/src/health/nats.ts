/**
 * Skuld/Verðandi health check — verifies NATS JetStream connectivity.
 * Returns "up" if NATS is reachable, "down" otherwise.
 * Never throws — always returns a status string.
 */
export async function checkNats(): Promise<"up" | "down"> {
  const url = process.env["NATS_URL"] ?? "nats://localhost:4222";

  try {
    // Dynamically import nats to avoid requiring it at startup when not configured.
    const natsModule = await import("nats").catch(() => null);
    if (!natsModule) return "down";

    const { connect } = natsModule;
    const nc = await connect({ servers: url, timeout: 3000 });
    // Verify JetStream is available
    const jsm = await nc.jetstreamManager();
    await jsm.streams.info("WYRD").catch(() => {
      // Stream may not exist yet — that's fine, the server is reachable
    });
    await nc.drain();
    return "up";
  } catch {
    return "down";
  }
}
