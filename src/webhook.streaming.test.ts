import { beforeEach, describe, expect, it, vi } from "vitest";
import { VoiceCallConfigSchema, type VoiceCallConfig } from "./config.js";
import type { CoreConfig } from "./core-bridge.js";
import type { CallManager } from "./manager.js";
import type { VoiceCallProvider } from "./providers/base.js";
import type { CallRecord } from "./types.js";
import { VoiceCallWebhookServer } from "./webhook.js";

const streamResponseMock = vi.fn();
const generateVoiceResponseMock = vi.fn();

vi.mock("./streaming/index.js", async () => {
  const actual = await vi.importActual<typeof import("./streaming/index.js")>("./streaming/index.js");
  return {
    ...actual,
    streamResponse: streamResponseMock,
  };
});

vi.mock("./response-generator.js", () => ({
  generateVoiceResponse: generateVoiceResponseMock,
}));

const provider: VoiceCallProvider = {
  name: "mock",
  verifyWebhook: () => ({ ok: true, verifiedRequestKey: "mock:req:key" }),
  parseWebhookEvent: () => ({ events: [] }),
  initiateCall: async () => ({ providerCallId: "provider-call", status: "initiated" }),
  hangupCall: async () => {},
  playTts: async () => {},
  startListening: async () => {},
  stopListening: async () => {},
};

const createConfig = (overrides: Partial<VoiceCallConfig> = {}): VoiceCallConfig => {
  const base = VoiceCallConfigSchema.parse({});
  return {
    ...base,
    ...overrides,
    serve: {
      ...base.serve,
      ...(overrides.serve ?? {}),
    },
  };
};

const createCall = (): CallRecord => ({
  callId: "call-1",
  providerCallId: "provider-call-1",
  provider: "mock",
  direction: "inbound",
  state: "active",
  from: "+15550001234",
  to: "+15550005678",
  startedAt: Date.now(),
  transcript: [
    {
      timestamp: Date.now(),
      speaker: "user",
      text: "Tell me a joke",
      isFinal: true,
    },
  ],
  processedEventIds: [],
});

const baseCoreConfig: CoreConfig = {
  models: {
    providers: {
      openai: {
        baseUrl: "https://api.openai.com",
      },
    },
  },
};

describe("VoiceCallWebhookServer streaming auto-response", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("streams and speaks complete sentences as they arrive", async () => {
    streamResponseMock.mockImplementation(async function* () {
      yield "Hello there. How ";
      yield "are you today?";
    });

    const speak = vi.fn(async () => ({ success: true }));
    const manager = {
      getCall: vi.fn(() => createCall()),
      speak,
    } as unknown as CallManager;

    const server = new VoiceCallWebhookServer(createConfig(), manager, provider, baseCoreConfig);

    await (server as unknown as { handleInboundResponse: (id: string, msg: string) => Promise<void> })
      .handleInboundResponse("call-1", "Tell me a joke");

    expect(streamResponseMock).toHaveBeenCalledTimes(1);
    expect(speak.mock.calls.map((call) => call[1])).toEqual(["Hello there. How are you today?"]);
    expect(generateVoiceResponseMock).not.toHaveBeenCalled();
  });

  it("pre-queues the next streamed chunk while current playback is still in progress", async () => {
    streamResponseMock.mockImplementation(async function* () {
      yield "A".repeat(150) + ".";
      yield "B".repeat(150) + ".";
      yield "C".repeat(150) + ".";
    });

    let resolveFirstSpeak!: () => void;
    const firstSpeakGate = new Promise<void>((resolve) => {
      resolveFirstSpeak = resolve;
    });

    const speak = vi.fn(async () => {
      if (speak.mock.calls.length === 1) {
        await firstSpeakGate;
      }
      return { success: true };
    });

    const manager = {
      getCall: vi.fn(() => createCall()),
      speak,
    } as unknown as CallManager;

    const server = new VoiceCallWebhookServer(createConfig(), manager, provider, baseCoreConfig);
    const responsePromise = (
      server as unknown as { handleInboundResponse: (id: string, msg: string) => Promise<void> }
    ).handleInboundResponse("call-1", "Tell me a joke");

    await vi.waitFor(() => expect(speak).toHaveBeenCalledTimes(2));
    resolveFirstSpeak();
    await responsePromise;

    expect(speak).toHaveBeenCalledTimes(3);
  });

  it("falls back to non-streaming response when streaming fails", async () => {
    streamResponseMock.mockImplementation(async function* () {
      throw new Error("stream failed");
    });
    generateVoiceResponseMock.mockResolvedValue({ text: "Fallback response" });

    const speak = vi.fn(async () => ({ success: true }));
    const manager = {
      getCall: vi.fn(() => createCall()),
      speak,
    } as unknown as CallManager;

    const server = new VoiceCallWebhookServer(createConfig(), manager, provider, baseCoreConfig);

    await (server as unknown as { handleInboundResponse: (id: string, msg: string) => Promise<void> })
      .handleInboundResponse("call-1", "Tell me a joke");

    expect(generateVoiceResponseMock).toHaveBeenCalledTimes(1);
    expect(speak.mock.calls.map((call) => call[1])).toEqual(["Fallback response"]);
  });

  it("falls back to non-streaming response when stream yields no speakable chunks", async () => {
    streamResponseMock.mockImplementation(async function* () {
      yield "";
    });
    generateVoiceResponseMock.mockResolvedValue({ text: "Backup answer" });

    const speak = vi.fn(async () => ({ success: true }));
    const manager = {
      getCall: vi.fn(() => createCall()),
      speak,
    } as unknown as CallManager;

    const server = new VoiceCallWebhookServer(createConfig(), manager, provider, baseCoreConfig);

    await (server as unknown as { handleInboundResponse: (id: string, msg: string) => Promise<void> })
      .handleInboundResponse("call-1", "Tell me a joke");

    expect(generateVoiceResponseMock).toHaveBeenCalledTimes(1);
    expect(speak.mock.calls.map((call) => call[1])).toEqual(["Backup answer"]);
  });

  it("merges fragmented turns using continuation delay and final debounce", async () => {
    vi.useFakeTimers();
    try {
      const manager = {
        getCall: vi.fn(() => createCall()),
        speak: vi.fn(async () => ({ success: true })),
      } as unknown as CallManager;

      const server = new VoiceCallWebhookServer(createConfig(), manager, provider, baseCoreConfig);
      const handleInboundResponseMock = vi.fn(async () => {});
      (
        server as unknown as { handleInboundResponse: (id: string, msg: string) => Promise<void> }
      ).handleInboundResponse = handleInboundResponseMock;

      (server as unknown as { enqueueUserTurn: (id: string, msg: string) => void }).enqueueUserTurn(
        "call-1",
        "Are we leveraging",
      );
      await vi.advanceTimersByTimeAsync(2500);
      expect(handleInboundResponseMock).toHaveBeenCalledTimes(0);

      (server as unknown as { enqueueUserTurn: (id: string, msg: string) => void }).enqueueUserTurn(
        "call-1",
        "OpenAI's real-time voice API.",
      );
      await vi.advanceTimersByTimeAsync(499);
      expect(handleInboundResponseMock).toHaveBeenCalledTimes(0);

      await vi.advanceTimersByTimeAsync(1);
      expect(handleInboundResponseMock).toHaveBeenCalledTimes(1);
      expect(handleInboundResponseMock).toHaveBeenCalledWith(
        "call-1",
        "Are we leveraging OpenAI's real-time voice API.",
      );
    } finally {
      vi.useRealTimers();
    }
  });
});
