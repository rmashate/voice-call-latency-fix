import { spawn } from "node:child_process";
import http from "node:http";
import { URL } from "node:url";
import {
  isRequestBodyLimitError,
  readRequestBodyWithLimit,
  requestBodyErrorToText,
} from "openclaw/plugin-sdk";
import type { VoiceCallConfig } from "./config.js";
import type { CoreConfig } from "./core-bridge.js";
import type { CallManager } from "./manager.js";
import type { MediaStreamConfig } from "./media-stream.js";
import { MediaStreamHandler } from "./media-stream.js";
import type { VoiceCallProvider } from "./providers/base.js";
import { OpenAIRealtimeSTTProvider } from "./providers/stt-openai-realtime.js";
import type { TwilioProvider } from "./providers/twilio.js";
import { SentenceChunker, streamResponse } from "./streaming/index.js";
import type { NormalizedEvent, WebhookContext } from "./types.js";
import { startStaleCallReaper } from "./webhook/stale-call-reaper.js";

const MAX_WEBHOOK_BODY_BYTES = 1024 * 1024;
const STREAMING_TTS_PREFETCH_CHUNKS = 2;
const STREAMING_CHUNK_MAX_CHARS = 320;
const STREAMING_CHUNK_MIN_CHARS = 140;
const STREAMING_CHUNK_MAX_SENTENCES = 3;
const DEFAULT_TURN_DEBOUNCE_MS = 500;
const DEFAULT_TURN_CONTINUATION_MS = 3000;
const DEFAULT_ENGLISH_MIN_LATIN_RATIO = 0.7;
const BARGE_IN_MIN_PARTIAL_CHARS = 4;
const BARGE_IN_MIN_TRANSCRIPT_CHARS = 2;

/**
 * HTTP server for receiving voice call webhooks from providers.
 * Supports WebSocket upgrades for media streams when streaming is enabled.
 */
export class VoiceCallWebhookServer {
  private server: http.Server | null = null;
  private config: VoiceCallConfig;
  private manager: CallManager;
  private provider: VoiceCallProvider;
  private coreConfig: CoreConfig | null;
  private stopStaleCallReaper: (() => void) | null = null;

  /** Media stream handler for bidirectional audio (when streaming enabled) */
  private mediaStreamHandler: MediaStreamHandler | null = null;
  /** Pending user transcript fragments awaiting aggregation per call. */
  private pendingUserTurns = new Map<
    string,
    {
      text: string;
      timer: ReturnType<typeof setTimeout>;
    }
  >();
  /** Serialize LLM response generation/playback per call to avoid overlap. */
  private responseChains = new Map<string, Promise<void>>();
  /** Track whether we already interrupted bot speech in the current speech segment. */
  private speechBargeInState = new Map<string, { interrupted: boolean }>();

  constructor(
    config: VoiceCallConfig,
    manager: CallManager,
    provider: VoiceCallProvider,
    coreConfig?: CoreConfig,
  ) {
    this.config = config;
    this.manager = manager;
    this.provider = provider;
    this.coreConfig = coreConfig ?? null;

    // Initialize media stream handler if streaming is enabled
    if (config.streaming?.enabled) {
      this.initializeMediaStreaming();
    }
  }

  /**
   * Get the media stream handler (for wiring to provider).
   */
  getMediaStreamHandler(): MediaStreamHandler | null {
    return this.mediaStreamHandler;
  }

  /**
   * Initialize media streaming with OpenAI Realtime STT.
   */
  private initializeMediaStreaming(): void {
    const apiKey = this.config.streaming?.openaiApiKey || process.env.OPENAI_API_KEY;

    if (!apiKey) {
      console.warn("[voice-call] Streaming enabled but no OpenAI API key found");
      return;
    }

    const sttProvider = new OpenAIRealtimeSTTProvider({
      apiKey,
      model: this.config.streaming?.sttModel,
      silenceDurationMs: this.config.streaming?.silenceDurationMs,
      vadThreshold: this.config.streaming?.vadThreshold,
    });

    const streamConfig: MediaStreamConfig = {
      sttProvider,
      preStartTimeoutMs: this.config.streaming?.preStartTimeoutMs,
      maxPendingConnections: this.config.streaming?.maxPendingConnections,
      maxPendingConnectionsPerIp: this.config.streaming?.maxPendingConnectionsPerIp,
      maxConnections: this.config.streaming?.maxConnections,
      shouldAcceptStream: ({ callId, token }) => {
        const call = this.manager.getCallByProviderCallId(callId);
        if (!call) {
          return false;
        }
        if (this.provider.name === "twilio") {
          const twilio = this.provider as TwilioProvider;
          if (!twilio.isValidStreamToken(callId, token)) {
            console.warn(`[voice-call] Rejecting media stream: invalid token for ${callId}`);
            return false;
          }
        }
        return true;
      },
      onTranscript: (providerCallId, transcript) => {
        console.log(`[voice-call] Transcript for ${providerCallId}: ${transcript}`);
        if (!this.shouldProcessTranscript(transcript)) {
          console.log(
            `[voice-call] Dropping non-English/invalid transcript for ${providerCallId}: "${transcript}"`,
          );
          return;
        }
        this.maybeInterruptTtsForBargeIn(providerCallId, transcript, true);

        // Look up our internal call ID from the provider call ID
        const call = this.manager.getCallByProviderCallId(providerCallId);
        if (!call) {
          console.warn(`[voice-call] No active call found for provider ID: ${providerCallId}`);
          return;
        }

        // Create a speech event and process it through the manager
        const event: NormalizedEvent = {
          id: `stream-transcript-${Date.now()}`,
          type: "call.speech",
          callId: call.callId,
          providerCallId,
          timestamp: Date.now(),
          transcript,
          isFinal: true,
        };
        this.manager.processEvent(event);

        // Auto-respond in conversation mode (inbound always, outbound if mode is conversation)
        const callMode = call.metadata?.mode as string | undefined;
        const shouldRespond = call.direction === "inbound" || callMode === "conversation";
        if (shouldRespond) {
          this.enqueueUserTurn(call.callId, transcript);
        }
      },
      onSpeechStart: (providerCallId) => {
        this.speechBargeInState.set(providerCallId, { interrupted: false });
      },
      onPartialTranscript: (callId, partial) => {
        console.log(`[voice-call] Partial for ${callId}: ${partial}`);
        this.maybeInterruptTtsForBargeIn(callId, partial, false);
      },
      onConnect: (callId, streamSid) => {
        console.log(`[voice-call] Media stream connected: ${callId} -> ${streamSid}`);
        // Register stream with provider for TTS routing
        if (this.provider.name === "twilio") {
          (this.provider as TwilioProvider).registerCallStream(callId, streamSid);
        }

        // Speak initial message if one was provided when call was initiated
        // Use setTimeout to allow stream setup to complete
        setTimeout(() => {
          this.manager.speakInitialMessage(callId).catch((err) => {
            console.warn(`[voice-call] Failed to speak initial message:`, err);
          });
        }, 500);
      },
      onDisconnect: (callId) => {
        console.log(`[voice-call] Media stream disconnected: ${callId}`);
        // Auto-end call when media stream disconnects to prevent stuck calls.
        // Without this, calls can remain active indefinitely after the stream closes.
        const disconnectedCall = this.manager.getCallByProviderCallId(callId);
        if (disconnectedCall) {
          console.log(
            `[voice-call] Auto-ending call ${disconnectedCall.callId} on stream disconnect`,
          );
          void this.manager.endCall(disconnectedCall.callId).catch((err) => {
            console.warn(`[voice-call] Failed to auto-end call ${disconnectedCall.callId}:`, err);
          });
        }
        if (this.provider.name === "twilio") {
          (this.provider as TwilioProvider).unregisterCallStream(callId);
        }
        this.speechBargeInState.delete(callId);
        this.clearPendingUserTurn(callId);
        this.responseChains.delete(callId);
      },
    };

    this.mediaStreamHandler = new MediaStreamHandler(streamConfig);
    console.log("[voice-call] Media streaming initialized");
  }

  private maybeInterruptTtsForBargeIn(
    providerCallId: string,
    transcript: string,
    isFinal: boolean,
  ): void {
    if (this.provider.name !== "twilio") {
      return;
    }

    const text = transcript.trim();
    if (!text) {
      return;
    }

    const minLength = isFinal ? BARGE_IN_MIN_TRANSCRIPT_CHARS : BARGE_IN_MIN_PARTIAL_CHARS;
    if (text.length < minLength) {
      return;
    }

    const state = this.speechBargeInState.get(providerCallId);
    if (state?.interrupted) {
      return;
    }

    (this.provider as TwilioProvider).clearTtsQueue(providerCallId);
    this.speechBargeInState.set(providerCallId, { interrupted: true });
  }

  private enqueueUserTurn(callId: string, transcript: string): void {
    const text = transcript.trim();
    if (!text) {
      return;
    }

    const existing = this.pendingUserTurns.get(callId);
    const merged = existing ? `${existing.text} ${text}`.replace(/\s+/g, " ").trim() : text;
    if (existing) {
      clearTimeout(existing.timer);
    }

    const shouldUseContinuationDelay = this.shouldAggregateTurn(merged);
    const delayMs = shouldUseContinuationDelay
      ? this.config.streaming?.turnContinuationMs ?? DEFAULT_TURN_CONTINUATION_MS
      : this.config.streaming?.turnDebounceMs ?? DEFAULT_TURN_DEBOUNCE_MS;

    const timer = setTimeout(() => {
      const pending = this.pendingUserTurns.get(callId);
      if (!pending) {
        return;
      }
      this.pendingUserTurns.delete(callId);
      this.enqueueResponse(callId, pending.text);
    }, delayMs);
    timer.unref?.();

    this.pendingUserTurns.set(callId, {
      text: merged,
      timer,
    });
  }

  private shouldAggregateTurn(text: string): boolean {
    const trimmed = text.trim();
    if (!trimmed) {
      return false;
    }

    // Keep very short utterances open briefly in case VAD split a sentence mid-turn.
    if (trimmed.length < 24) {
      return true;
    }

    // If there is no natural sentence ending, hold briefly for possible continuation.
    return !/[.!?]["')\]]*$/.test(trimmed);
  }

  private shouldProcessTranscript(transcript: string): boolean {
    const text = transcript.trim();
    if (!text) {
      return false;
    }

    if (!this.config.streaming?.filterNonEnglishTranscripts) {
      return true;
    }

    const minLatinRatio =
      this.config.streaming?.englishMinLatinRatio ?? DEFAULT_ENGLISH_MIN_LATIN_RATIO;
    return this.isLikelyEnglish(text, minLatinRatio);
  }

  private isLikelyEnglish(text: string, minLatinRatio: number): boolean {
    const chars = [...text].filter((ch) => !/\s/u.test(ch));
    if (chars.length === 0) {
      return false;
    }

    let latinOrAsciiCount = 0;
    for (const ch of chars) {
      const code = ch.charCodeAt(0);
      const isAscii = code <= 0x7f;
      const isLatinScript = /\p{Script=Latin}/u.test(ch);
      if (isAscii || isLatinScript) {
        latinOrAsciiCount += 1;
      }
    }

    return latinOrAsciiCount / chars.length >= minLatinRatio;
  }

  private enqueueResponse(callId: string, message: string): void {
    const previous = this.responseChains.get(callId) ?? Promise.resolve();
    const next = previous
      .catch(() => undefined)
      .then(async () => {
        await this.handleInboundResponse(callId, message);
      })
      .catch((err) => {
        console.warn(`[voice-call] Failed to auto-respond:`, err);
      });

    const tracked = next.finally(() => {
      if (this.responseChains.get(callId) === tracked) {
        this.responseChains.delete(callId);
      }
    });
    this.responseChains.set(callId, tracked);
  }

  private clearPendingUserTurn(providerCallId: string): void {
    const call = this.manager.getCallByProviderCallId(providerCallId);
    if (!call) {
      return;
    }
    const pending = this.pendingUserTurns.get(call.callId);
    if (!pending) {
      return;
    }
    clearTimeout(pending.timer);
    this.pendingUserTurns.delete(call.callId);
  }

  /**
   * Start the webhook server.
   */
  async start(): Promise<string> {
    const { port, bind, path: webhookPath } = this.config.serve;
    const streamPath = this.config.streaming?.streamPath || "/voice/stream";

    return new Promise((resolve, reject) => {
      this.server = http.createServer((req, res) => {
        this.handleRequest(req, res, webhookPath).catch((err) => {
          console.error("[voice-call] Webhook error:", err);
          res.statusCode = 500;
          res.end("Internal Server Error");
        });
      });

      // Handle WebSocket upgrades for media streams
      if (this.mediaStreamHandler) {
        this.server.on("upgrade", (request, socket, head) => {
          const path = this.getUpgradePathname(request);
          if (path === streamPath) {
            console.log("[voice-call] WebSocket upgrade for media stream");
            this.mediaStreamHandler?.handleUpgrade(request, socket, head);
          } else {
            socket.destroy();
          }
        });
      }

      this.server.on("error", reject);

      this.server.listen(port, bind, () => {
        const url = `http://${bind}:${port}${webhookPath}`;
        console.log(`[voice-call] Webhook server listening on ${url}`);
        if (this.mediaStreamHandler) {
          console.log(`[voice-call] Media stream WebSocket on ws://${bind}:${port}${streamPath}`);
        }
        resolve(url);

        // Start the stale call reaper if configured
        this.stopStaleCallReaper = startStaleCallReaper({
          manager: this.manager,
          staleCallReaperSeconds: this.config.staleCallReaperSeconds,
        });
      });
    });
  }

  /**
   * Stop the webhook server.
   */
  async stop(): Promise<void> {
    if (this.stopStaleCallReaper) {
      this.stopStaleCallReaper();
      this.stopStaleCallReaper = null;
    }
    return new Promise((resolve) => {
      if (this.server) {
        this.server.close(() => {
          this.server = null;
          resolve();
        });
      } else {
        resolve();
      }
    });
  }

  private getUpgradePathname(request: http.IncomingMessage): string | null {
    try {
      const host = request.headers.host || "localhost";
      return new URL(request.url || "/", `http://${host}`).pathname;
    } catch {
      return null;
    }
  }

  /**
   * Handle incoming HTTP request.
   */
  private async handleRequest(
    req: http.IncomingMessage,
    res: http.ServerResponse,
    webhookPath: string,
  ): Promise<void> {
    const url = new URL(req.url || "/", `http://${req.headers.host}`);

    // Check path
    if (!url.pathname.startsWith(webhookPath)) {
      res.statusCode = 404;
      res.end("Not Found");
      return;
    }

    // Only accept POST
    if (req.method !== "POST") {
      res.statusCode = 405;
      res.end("Method Not Allowed");
      return;
    }

    // Read body
    let body = "";
    try {
      body = await this.readBody(req, MAX_WEBHOOK_BODY_BYTES);
    } catch (err) {
      if (isRequestBodyLimitError(err, "PAYLOAD_TOO_LARGE")) {
        res.statusCode = 413;
        res.end("Payload Too Large");
        return;
      }
      if (isRequestBodyLimitError(err, "REQUEST_BODY_TIMEOUT")) {
        res.statusCode = 408;
        res.end(requestBodyErrorToText("REQUEST_BODY_TIMEOUT"));
        return;
      }
      throw err;
    }

    // Build webhook context
    const ctx: WebhookContext = {
      headers: req.headers as Record<string, string | string[] | undefined>,
      rawBody: body,
      url: `http://${req.headers.host}${req.url}`,
      method: "POST",
      query: Object.fromEntries(url.searchParams),
      remoteAddress: req.socket.remoteAddress ?? undefined,
    };

    // Verify signature
    const verification = this.provider.verifyWebhook(ctx);
    if (!verification.ok) {
      console.warn(`[voice-call] Webhook verification failed: ${verification.reason}`);
      res.statusCode = 401;
      res.end("Unauthorized");
      return;
    }
    if (!verification.verifiedRequestKey) {
      console.warn("[voice-call] Webhook verification succeeded without request identity key");
      res.statusCode = 401;
      res.end("Unauthorized");
      return;
    }

    // Parse events
    const result = this.provider.parseWebhookEvent(ctx, {
      verifiedRequestKey: verification.verifiedRequestKey,
    });

    // Process each event
    if (verification.isReplay) {
      console.warn("[voice-call] Replay detected; skipping event side effects");
    } else {
      for (const event of result.events) {
        try {
          this.manager.processEvent(event);
        } catch (err) {
          console.error(`[voice-call] Error processing event ${event.type}:`, err);
        }
      }
    }

    // Send response
    res.statusCode = result.statusCode || 200;

    if (result.providerResponseHeaders) {
      for (const [key, value] of Object.entries(result.providerResponseHeaders)) {
        res.setHeader(key, value);
      }
    }

    res.end(result.providerResponseBody || "OK");
  }

  /**
   * Read request body as string with timeout protection.
   */
  private readBody(
    req: http.IncomingMessage,
    maxBytes: number,
    timeoutMs = 30_000,
  ): Promise<string> {
    return readRequestBodyWithLimit(req, { maxBytes, timeoutMs });
  }

  /**
   * Handle auto-response for inbound calls using the agent system.
   * Supports tool calling for richer voice interactions.
   */
  private async handleInboundResponse(callId: string, userMessage: string): Promise<void> {
    console.log(`[voice-call] Auto-responding to inbound call ${callId}: "${userMessage}"`);

    // Get call context for conversation history
    const call = this.manager.getCall(callId);
    if (!call) {
      console.warn(`[voice-call] Call ${callId} not found for auto-response`);
      return;
    }

    if (!this.coreConfig) {
      console.warn("[voice-call] Core config missing; skipping auto-response");
      return;
    }

    try {
      const chunker = new SentenceChunker(STREAMING_CHUNK_MAX_CHARS, {
        minLength: STREAMING_CHUNK_MIN_CHARS,
        maxSentences: STREAMING_CHUNK_MAX_SENTENCES,
      });
      let spokeAnyStreamingChunk = false;
      const pendingSpeak: Array<Promise<void>> = [];

      const queueStreamingSpeak = (chunk: string): void => {
        const speakPromise = this.manager.speak(callId, chunk).then((speakResult) => {
          if (!speakResult.success) {
            throw new Error(speakResult.error ?? "Unable to speak streamed chunk");
          }
        });

        pendingSpeak.push(speakPromise);
        spokeAnyStreamingChunk = true;
      };

      const drainStreamingSpeak = async (count = 1): Promise<void> => {
        for (let i = 0; i < count && pendingSpeak.length > 0; i++) {
          await pendingSpeak.shift();
        }
      };

      try {
        for await (const textDelta of streamResponse({
          voiceConfig: this.config,
          coreConfig: this.coreConfig,
          transcript: call.transcript,
          userMessage,
          timeoutMs: this.config.responseTimeoutMs,
        })) {
          const chunks = chunker.feed(textDelta);
          for (const chunk of chunks) {
            queueStreamingSpeak(chunk);
            if (pendingSpeak.length >= STREAMING_TTS_PREFETCH_CHUNKS) {
              await drainStreamingSpeak();
            }
          }
        }

        const tail = chunker.flush();
        if (tail) {
          queueStreamingSpeak(tail);
        }

        await drainStreamingSpeak(pendingSpeak.length);

        if (spokeAnyStreamingChunk) {
          return;
        }
      } catch (err) {
        if (err instanceof Error && /Call not found/i.test(err.message)) {
          return;
        }
        console.error(
          `[voice-call] Streaming response failed for call ${callId}; falling back to non-streaming`,
          err,
        );
        if (spokeAnyStreamingChunk) {
          await Promise.allSettled(pendingSpeak);
          return;
        }
      }

      const { generateVoiceResponse } = await import("./response-generator.js");

      let result: Awaited<ReturnType<typeof generateVoiceResponse>>;
      try {
        result = await generateVoiceResponse({
          voiceConfig: this.config,
          coreConfig: this.coreConfig,
          callId,
          from: call.from,
          transcript: call.transcript,
          userMessage,
        });
      } catch (fallbackError) {
        console.error(`[voice-call] Non-streaming response generation failed for ${callId}:`, fallbackError);
        return;
      }

      if (result.error) {
        console.error(`[voice-call] Response generation error: ${result.error}`);
        return;
      }

      if (result.text) {
        console.log(`[voice-call] AI response: "${result.text}"`);
        const speakResult = await this.manager.speak(callId, result.text);
        if (!speakResult.success) {
          console.error(`[voice-call] Failed to speak fallback response: ${speakResult.error}`);
        }
      }
    } catch (err) {
      console.error(`[voice-call] Auto-response pipeline error for ${callId}:`, err);
    }
  }
}

/**
 * Resolve the current machine's Tailscale DNS name.
 */
export type TailscaleSelfInfo = {
  dnsName: string | null;
  nodeId: string | null;
};

/**
 * Run a tailscale command with timeout, collecting stdout.
 */
function runTailscaleCommand(
  args: string[],
  timeoutMs = 2500,
): Promise<{ code: number; stdout: string }> {
  return new Promise((resolve) => {
    const proc = spawn("tailscale", args, {
      stdio: ["ignore", "pipe", "pipe"],
    });

    let stdout = "";
    proc.stdout.on("data", (data) => {
      stdout += data;
    });

    const timer = setTimeout(() => {
      proc.kill("SIGKILL");
      resolve({ code: -1, stdout: "" });
    }, timeoutMs);

    proc.on("close", (code) => {
      clearTimeout(timer);
      resolve({ code: code ?? -1, stdout });
    });
  });
}

export async function getTailscaleSelfInfo(): Promise<TailscaleSelfInfo | null> {
  const { code, stdout } = await runTailscaleCommand(["status", "--json"]);
  if (code !== 0) {
    return null;
  }

  try {
    const status = JSON.parse(stdout);
    return {
      dnsName: status.Self?.DNSName?.replace(/\.$/, "") || null,
      nodeId: status.Self?.ID || null,
    };
  } catch {
    return null;
  }
}

export async function getTailscaleDnsName(): Promise<string | null> {
  const info = await getTailscaleSelfInfo();
  return info?.dnsName ?? null;
}

export async function setupTailscaleExposureRoute(opts: {
  mode: "serve" | "funnel";
  path: string;
  localUrl: string;
}): Promise<string | null> {
  const dnsName = await getTailscaleDnsName();
  if (!dnsName) {
    console.warn("[voice-call] Could not get Tailscale DNS name");
    return null;
  }

  const { code } = await runTailscaleCommand([
    opts.mode,
    "--bg",
    "--yes",
    "--set-path",
    opts.path,
    opts.localUrl,
  ]);

  if (code === 0) {
    const publicUrl = `https://${dnsName}${opts.path}`;
    console.log(`[voice-call] Tailscale ${opts.mode} active: ${publicUrl}`);
    return publicUrl;
  }

  console.warn(`[voice-call] Tailscale ${opts.mode} failed`);
  return null;
}

export async function cleanupTailscaleExposureRoute(opts: {
  mode: "serve" | "funnel";
  path: string;
}): Promise<void> {
  await runTailscaleCommand([opts.mode, "off", opts.path]);
}

/**
 * Setup Tailscale serve/funnel for the webhook server.
 * This is a helper that shells out to `tailscale serve` or `tailscale funnel`.
 */
export async function setupTailscaleExposure(config: VoiceCallConfig): Promise<string | null> {
  if (config.tailscale.mode === "off") {
    return null;
  }

  const mode = config.tailscale.mode === "funnel" ? "funnel" : "serve";
  // Include the path suffix so tailscale forwards to the correct endpoint
  // (tailscale strips the mount path prefix when proxying)
  const localUrl = `http://127.0.0.1:${config.serve.port}${config.serve.path}`;
  return setupTailscaleExposureRoute({
    mode,
    path: config.tailscale.path,
    localUrl,
  });
}

/**
 * Cleanup Tailscale serve/funnel.
 */
export async function cleanupTailscaleExposure(config: VoiceCallConfig): Promise<void> {
  if (config.tailscale.mode === "off") {
    return;
  }

  const mode = config.tailscale.mode === "funnel" ? "funnel" : "serve";
  await cleanupTailscaleExposureRoute({ mode, path: config.tailscale.path });
}
