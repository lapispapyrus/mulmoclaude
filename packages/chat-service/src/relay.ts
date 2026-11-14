// @package-contract — see ./types.ts
//
// Shared core of the bridge chat flow. HTTP (router) and socket.io
// transports both call the `RelayFn` this factory returns. DI-pure:
// all host-app concerns (state store, command handler, agent entry
// point, session events, role lookup, logger) arrive through
// `createRelay(deps)` so the module has no direct imports from the
// host.

import { EVENT_TYPES } from "@mulmobridge/protocol";
import type { ChatStateStore, TransportChatState } from "./chat-state.js";
import type { CommandHandler } from "./commands.js";
import type { Attachment, Logger, OnSessionEventFn, Role, StartChatFn, StartChatResult } from "./types.js";

type BridgeOptions = Readonly<Record<string, string | number | boolean>>;

// ── Types ────────────────────────────────────────────────────

export interface RelayParams {
  transportId: string;
  externalChatId: string;
  text: string;
  attachments?: Attachment[];
  /** Flat primitive bag captured at handshake time (string /
   *  number / boolean values only — see socket.ts sanitiser).
   *  Forwarded to the host app's startChat callback as
   *  `bridgeOptions`. Empty when the bridge didn't send any.
   *  See plans/done/feat-bridge-options-passthrough.md. */
  bridgeOptions?: BridgeOptions;
  /** Called for each text chunk as the agent generates it. Used by
   *  the socket transport to stream text to the bridge in real time
   *  (Phase C of #268). */
  onChunk?: (text: string) => void;
}

export type RelayResult = { kind: "ok"; reply: string } | { kind: "error"; status: number; message: string };

export type RelayFn = (params: RelayParams) => Promise<RelayResult>;

export interface RelayDeps {
  store: ChatStateStore;
  handleCommand: CommandHandler;
  startChat: StartChatFn;
  onSessionEvent: OnSessionEventFn;
  getRole: (roleId: string) => Role;
  defaultRoleId: string;
  logger: Logger;
  /** How often a held busy-session batch retries startChat. Tests
   *  shorten it; production uses BUSY_POLL_MS. */
  busyPollMs?: number;
}

// ── Constants ────────────────────────────────────────────────

// 2026-11-05: 5 -> 15 min. Replies finished after this are lost. The bridge client's own timeout must stay longer.
const REPLY_TIMEOUT_MS = 15 * 60 * 1000;

// Messages that arrive while the session is busy (startChat → 409) are
// held and sent together as ONE turn when the running turn ends, instead
// of being rejected (2026-11-07). The last held message gets the reply;
// the earlier ones get BUSY_MERGED_NOTE. The bridge client's own timeout
// must exceed BUSY_MAX_WAIT_MS + REPLY_TIMEOUT_MS.
const BUSY_POLL_MS = 3 * 1000;
const BUSY_MAX_WAIT_MS = 10 * 60 * 1000;
const BUSY_MERGED_NOTE = "（続けて届いたメッセージと合わせて、次の返信でまとめて答えます）";
const BUSY_GAVE_UP = "前の処理が長引いたため、このメッセージは秘書に渡せませんでした。もう一度送ってください。";

interface HeldMessage {
  text: string;
  attachments?: Attachment[];
  bridgeOptions?: BridgeOptions;
  onChunk?: (text: string) => void;
  resolve: (result: RelayResult) => void;
}

interface HeldBatch {
  transportId: string;
  chatState: TransportChatState;
  items: HeldMessage[];
  startedAt: number;
}

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
const isBusy = (result: StartChatResult) => result.kind === "error" && result.status === 409;

// ── Factory ──────────────────────────────────────────────────

export function createRelay(deps: RelayDeps): RelayFn {
  const { store, handleCommand, startChat, onSessionEvent, getRole, defaultRoleId, logger } = deps;
  const busyPollMs = deps.busyPollMs ?? BUSY_POLL_MS;
  const heldBatches = new Map<string, HeldBatch>();

  // Collect the agent's reply for a started (or failed) turn.
  async function finishTurn(
    result: StartChatResult,
    transportId: string,
    chatState: TransportChatState,
    onChunk?: (text: string) => void,
  ): Promise<RelayResult> {
    if (result.kind === "error") {
      logger.error("chat-service", "startChat failed", { transportId, externalChatId: chatState.externalChatId, error: result.error });
      return { kind: "error", status: result.status ?? 500, message: `Error: ${result.error}` };
    }
    try {
      const reply = await collectAgentReply(onSessionEvent, chatState.sessionId, onChunk);
      await store.setChatState(transportId, { ...chatState, updatedAt: new Date().toISOString() });
      return { kind: "ok", reply };
    } catch (err) {
      logger.error("chat-service", "reply collection failed", { transportId, externalChatId: chatState.externalChatId, error: String(err) });
      return { kind: "error", status: 500, message: "Error: failed to collect agent reply" };
    }
  }

  function holdMessage(transportId: string, chatState: TransportChatState, message: Omit<HeldMessage, "resolve">): Promise<RelayResult> {
    return new Promise((resolve) => {
      let batch = heldBatches.get(chatState.sessionId);
      if (!batch) {
        batch = { transportId, chatState, items: [], startedAt: Date.now() };
        heldBatches.set(chatState.sessionId, batch);
        void drainHeld(chatState.sessionId);
      }
      batch.items.push({ ...message, resolve });
      logger.info("chat-service", "message held while session busy", { transportId, sessionId: chatState.sessionId, held: batch.items.length });
    });
  }

  function startMerged(batch: HeldBatch, count: number): Promise<StartChatResult> {
    const items = batch.items.slice(0, count);
    const attachments = items.flatMap((item) => item.attachments ?? []);
    return startChat({
      message: items.map((item) => item.text).join("\n\n"),
      roleId: batch.chatState.roleId,
      chatSessionId: batch.chatState.sessionId,
      attachments: attachments.length > 0 ? attachments : undefined,
      origin: "bridge",
      bridgeOptions: items[items.length - 1].bridgeOptions,
    });
  }

  // Retry until the session is free, then send everything held so far
  // as one message. Messages held after the snapshot form the next batch.
  async function drainHeld(sessionId: string): Promise<void> {
    for (;;) {
      await sleep(busyPollMs);
      const batch = heldBatches.get(sessionId);
      if (!batch) return;
      const count = batch.items.length;
      const result = await startMerged(batch, count);
      if (!isBusy(result)) return deliverMerged(sessionId, batch, count, result);
      if (Date.now() - batch.startedAt > BUSY_MAX_WAIT_MS) return giveUpHeld(sessionId, batch);
    }
  }

  async function deliverMerged(sessionId: string, batch: HeldBatch, count: number, result: StartChatResult): Promise<void> {
    const taken = batch.items.splice(0, count);
    if (batch.items.length > 0) {
      batch.startedAt = Date.now();
      void drainHeld(sessionId);
    } else {
      heldBatches.delete(sessionId);
    }
    logger.info("chat-service", "held messages sent as one turn", { sessionId, merged: taken.length });
    const last = taken[taken.length - 1];
    taken.slice(0, -1).forEach((item) => item.resolve({ kind: "ok", reply: BUSY_MERGED_NOTE }));
    last.resolve(await finishTurn(result, batch.transportId, batch.chatState, last.onChunk));
  }

  function giveUpHeld(sessionId: string, batch: HeldBatch): void {
    heldBatches.delete(sessionId);
    logger.warn("chat-service", "held messages dropped after max wait", { sessionId, dropped: batch.items.length });
    batch.items.forEach((item) => item.resolve({ kind: "ok", reply: BUSY_GAVE_UP }));
  }

  return async function relayMessage(params: RelayParams): Promise<RelayResult> {
    const { transportId, externalChatId, attachments, bridgeOptions } = params;
    let { text } = params;

    // Log attachment summary (count + mimeTypes) — NEVER log raw
    // base64 data (performance, log size, information leak risk).
    const attachmentSummary = attachments
      ? {
          count: attachments.length,
          mimeTypes: attachments.map((a) => a.mimeType),
        }
      : undefined;
    logger.info("chat-service", "message received", {
      transportId,
      externalChatId,
      textLength: text.length,
      ...(attachmentSummary ? { attachments: attachmentSummary } : {}),
    });

    let chatState = await store.getChatState(transportId, externalChatId);
    if (!chatState) {
      // Only on FIRST contact do we honour `bridgeOptions.defaultRole`
      // — once the session exists, whatever role the user / command
      // handler settled on is the source of truth. An unknown role
      // id silently falls back to the host-app default (we log it so
      // a typo in the bridge's env var is discoverable).
      const resolved = resolveDefaultRole(bridgeOptions, getRole, defaultRoleId, logger, transportId);
      chatState = await store.resetChatState(transportId, externalChatId, resolved);
    }

    const commandResult = await handleCommand(text, transportId, chatState);
    if (commandResult) {
      // `forwardAs` means "reset/mutate state AND continue into the
      // agent with rewritten text" (see //{skill} shortcut). Without
      // it, short-circuit with the canned reply.
      if (!commandResult.forwardAs) {
        return { kind: "ok", reply: commandResult.reply };
      }
      if (commandResult.nextState) chatState = commandResult.nextState;
      text = commandResult.forwardAs;
    }

    // Keep arrival order: while a batch is held, newer messages join it
    // rather than racing it to startChat.
    if (heldBatches.has(chatState.sessionId)) {
      return holdMessage(transportId, chatState, { text, attachments, bridgeOptions, onChunk: params.onChunk });
    }

    const result = await startChat({
      message: text,
      roleId: chatState.roleId,
      chatSessionId: chatState.sessionId,
      attachments,
      origin: "bridge",
      // Host app may use other keys (e.g. a future `defaultModel`);
      // we forward the whole bag untouched.
      bridgeOptions,
    });

    if (isBusy(result)) {
      return holdMessage(transportId, chatState, { text, attachments, bridgeOptions, onChunk: params.onChunk });
    }
    return finishTurn(result, transportId, chatState, params.onChunk);
  };
}

// ── Internals ────────────────────────────────────────────────

// Resolve the role id to seed a NEW bridge chat state with. Prefers
// `bridgeOptions.defaultRole` when the bridge sent one and it names
// a role the host app actually has. Falls back to the host-app
// default on absence / unknown id (with a warn log so an env-var
// typo is traceable). Exported for direct unit testing.
export function resolveDefaultRole(
  bridgeOptions: BridgeOptions | undefined,
  getRole: (roleId: string) => Role,
  fallbackRoleId: string,
  logger: Logger,
  transportId: string,
): string {
  const requested = bridgeOptions?.defaultRole;
  if (typeof requested !== "string" || requested.length === 0) return fallbackRoleId;
  // `getRole` on an unknown id silently returns the first built-in
  // role — compare ids to catch that before we commit to it.
  const resolved = getRole(requested);
  if (resolved.id !== requested) {
    logger.warn("chat-service", "bridge requested unknown default role; falling back", {
      transportId,
      requested,
      fallback: fallbackRoleId,
    });
    return fallbackRoleId;
  }
  return resolved.id;
}

// Kept out of the factory closure so future packaging doesn't need
// to re-capture anything; `onSessionEvent` arrives as a plain param.
function collectAgentReply(onSessionEvent: OnSessionEventFn, chatSessionId: string, onChunk?: (text: string) => void): Promise<string> {
  return new Promise((resolve) => {
    const textChunks: string[] = [];

    const timer = setTimeout(() => {
      unsubscribe();
      resolve(textChunks.join("") || "The request timed out before a reply was generated.");
    }, REPLY_TIMEOUT_MS);

    const unsubscribe = onSessionEvent(chatSessionId, (event) => {
      const type = event.type as string;

      if (type === EVENT_TYPES.text) {
        const chunk = event.message as string;
        textChunks.push(chunk);
        onChunk?.(chunk);
      }

      if (type === EVENT_TYPES.error) {
        clearTimeout(timer);
        unsubscribe();
        resolve(`Error: ${event.message as string}`);
      }

      if (type === EVENT_TYPES.sessionFinished) {
        clearTimeout(timer);
        unsubscribe();
        resolve(textChunks.join("") || "The assistant completed the request but produced no text reply.");
      }
    });
  });
}
