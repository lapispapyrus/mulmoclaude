// Busy-session handling in the relay (2026-11-07).
//
// Messages that arrive while a turn is running used to be rejected
// with "A previous message is still being processed". They are now
// held and sent together as one turn when the running turn ends:
// the last held message gets the agent's reply, earlier ones get a
// short note.

import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { createRelay, type RelayResult } from "../src/relay.js";
import type { ChatStateStore, TransportChatState } from "../src/chat-state.js";
import type { Logger, SessionEventListener, StartChatParams, StartChatResult } from "../src/types.js";

const silentLogger: Logger = { error: () => {}, warn: () => {}, info: () => {}, debug: () => {} };

const STATE: TransportChatState = {
  externalChatId: "C1",
  sessionId: "slack-C1-1",
  roleId: "secretary",
  startedAt: "2026-11-07T00:00:00.000Z",
  updatedAt: "2026-11-07T00:00:00.000Z",
};

function fakeStore(): ChatStateStore {
  return {
    getChatState: async () => STATE,
    setChatState: async () => {},
    resetChatState: async () => STATE,
    connectSession: async () => STATE,
    generateSessionId: () => STATE.sessionId,
  };
}

// A fake agent: one turn at a time per session, finished by the test.
function fakeAgent() {
  const listeners = new Set<SessionEventListener>();
  const calls: string[] = [];
  let running = false;
  const startChat = async (params: StartChatParams): Promise<StartChatResult> => {
    if (running) return { kind: "error", error: "Session is already running", status: 409 };
    running = true;
    calls.push(params.message);
    return { kind: "started", chatSessionId: params.chatSessionId };
  };
  const onSessionEvent = (_sessionId: string, listener: SessionEventListener) => {
    listeners.add(listener);
    return () => listeners.delete(listener);
  };
  const finish = (text: string) => {
    running = false;
    for (const listener of [...listeners]) listener({ type: "text", message: text });
    for (const listener of [...listeners]) listener({ type: "session_finished" });
  };
  return { startChat, onSessionEvent, finish, calls };
}

function makeRelay(agent: ReturnType<typeof fakeAgent>) {
  return createRelay({
    store: fakeStore(),
    handleCommand: async () => null,
    startChat: agent.startChat,
    onSessionEvent: agent.onSessionEvent,
    getRole: (id) => ({ id, name: id }) as never,
    defaultRoleId: "secretary",
    logger: silentLogger,
    busyPollMs: 5,
  });
}

const send = (relay: ReturnType<typeof makeRelay>, text: string) => relay({ transportId: "slack", externalChatId: "C1", text });

async function waitFor(predicate: () => boolean): Promise<void> {
  for (let i = 0; i < 200 && !predicate(); i++) await new Promise((resolve) => setTimeout(resolve, 5));
  assert.ok(predicate(), "condition not reached");
}

describe("relay busy-session batching", () => {
  it("holds messages sent during a turn and answers them together", async () => {
    const agent = fakeAgent();
    const relay = makeRelay(agent);
    const first = send(relay, "A");
    await waitFor(() => agent.calls.length === 1);
    const second = send(relay, "B");
    const third = send(relay, "C");
    // let the held messages reach the busy check before the turn ends
    await new Promise((resolve) => setTimeout(resolve, 30));
    agent.finish("reply A");
    assert.deepEqual(await first, { kind: "ok", reply: "reply A" });
    await waitFor(() => agent.calls.length === 2);
    assert.equal(agent.calls[1], "B\n\nC");
    agent.finish("merged reply");
    const [secondResult, thirdResult]: RelayResult[] = await Promise.all([second, third]);
    assert.equal(secondResult.kind, "ok");
    assert.notEqual((secondResult as { reply: string }).reply, "merged reply");
    assert.deepEqual(thirdResult, { kind: "ok", reply: "merged reply" });
  });

  it("does not let a newer message jump ahead of a held batch", async () => {
    const agent = fakeAgent();
    const relay = makeRelay(agent);
    const first = send(relay, "A");
    await waitFor(() => agent.calls.length === 1);
    const second = send(relay, "B");
    // let the held messages reach the busy check before the turn ends
    await new Promise((resolve) => setTimeout(resolve, 30));
    agent.finish("reply A");
    const third = send(relay, "C");
    await first;
    await waitFor(() => agent.calls.length === 2);
    assert.equal(agent.calls[1], "B\n\nC");
    agent.finish("merged reply");
    assert.deepEqual(await third, { kind: "ok", reply: "merged reply" });
    await second;
  });

  it("sends a message straight through when the session is free", async () => {
    const agent = fakeAgent();
    const relay = makeRelay(agent);
    const only = send(relay, "solo");
    await waitFor(() => agent.calls.length === 1);
    agent.finish("solo reply");
    assert.deepEqual(await only, { kind: "ok", reply: "solo reply" });
    assert.deepEqual(agent.calls, ["solo"]);
  });
});
