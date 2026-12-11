import { createRequire } from "node:module";
import { KeywayError } from "./errors.js";

// Node fallback: Node 18's --test child processes and some worker runtimes
// expose neither globalThis.crypto nor process.getBuiltinModule. createRequire
// works in both ESM and CJS builds (built-ins need no resolution path).
function nodeRandomHex() {
  try {
    const req = createRequire(process.cwd() + "/");
    const nodeCrypto = req("node:crypto");
    if (typeof nodeCrypto?.randomBytes === "function") {
      return nodeCrypto.randomBytes(16).toString("hex");
    }
  } catch {
    // Not a Node runtime, or crypto unavailable — fall through to the error.
  }
  return undefined;
}

/**
 * Mint one random CSRF state token (16 bytes, hex).
 * Uses WebCrypto; falls back to Node's crypto on older runtimes.
 * @returns {string}
 */
export function generateState() {
  const g = globalThis.crypto;
  if (g?.getRandomValues) {
    const raw = g.getRandomValues(new Uint8Array(16));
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
 *
 * @param {string | URL} url
 * @returns {{ code: string, state: string }}
 */
export function parseCallbackUrl(url) {
  let parsed;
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
