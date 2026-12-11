import { createRequire } from "node:module";
import { KeywayError } from "./errors.js";

// Node fallback: Node 18's test-runner child processes and some worker
// runtimes expose neither globalThis.crypto nor process.getBuiltinModule.
// createRequire works in both ESM and CJS builds (built-ins need no path).
function nodeRandomHex(): string | undefined {
  try {
    const req = createRequire(process.cwd() + "/");
    const nodeCrypto = req("node:crypto") as { randomBytes?: (size: number) => Uint8Array };
    const bytes = nodeCrypto?.randomBytes?.(16);
    if (bytes) {
      return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
    }
  } catch {
    // Not a Node runtime, or crypto unavailable — fall through to the error.
  }
  return undefined;
}

/**
 * Mint one random CSRF state token (16 bytes, hex) via WebCrypto.
 * Available on Node 18+ and all modern browsers/runtimes; falls back to
 * Node's crypto where WebCrypto is not exposed.
 */
export function generateState(): string {
  const crypto = globalThis.crypto;
  if (crypto?.getRandomValues) {
    const raw = crypto.getRandomValues(new Uint8Array(16));
    return [...raw].map((b) => b.toString(16).padStart(2, "0")).join("");
  }
  const fallback = nodeRandomHex();
  if (fallback) return fallback;
  throw new KeywayError("internal", "no secure random source available");
}

/**
 * Extract `{code, state}` from an app callback URL.
 * Returns empty strings (not null) for missing params so the caller can
 * fail closed the same way the Go demo does before calling exchange.
 */
export function parseCallbackUrl(url: string | URL): { code: string; state: string } {
  let parsed: URL;
  try {
    parsed = typeof url === "string" ? new URL(url) : url;
  } catch {
    throw new KeywayError("invalid_request", "unreadable callback URL");
  }
  return {
    code: parsed.searchParams.get("code") ?? "",
    state: parsed.searchParams.get("state") ?? "",
  };
}
