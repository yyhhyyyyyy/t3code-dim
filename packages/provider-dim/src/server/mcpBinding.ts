// oxlint-disable effecttsgo/node-builtin-import -- the binding id is a synchronous hash of the thread id.
import * as NodeCrypto from "node:crypto";

/**
 * Dim mints T3's tool names from the binding id, so one id per T3 thread keeps them stable
 * after T3 closes the session at settle and reopens it for the next run.
 */
export function dimMcpBindingId(threadId: string): string {
  const bytes = NodeCrypto.createHash("sha256")
    .update(`t3code:dim-mcp-binding:${threadId}`)
    .digest()
    .subarray(0, 16);
  bytes[6] = (bytes[6]! & 0x0f) | 0x80;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = bytes.toString("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}
