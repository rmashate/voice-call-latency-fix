export type ChatMessage = {
  role: "system" | "user" | "assistant";
  content: string;
};

type TranscriptEntry = {
  speaker: "user" | "bot";
  text: string;
};

type VoiceConfigLike = {
  responseModel?: string;
  responseSystemPrompt?: string;
};

type CoreConfigLike = {
  models?: {
    providers?: Record<string, Record<string, unknown>>;
  };
};

export type StreamingResponseParams = {
  voiceConfig: VoiceConfigLike;
  coreConfig: CoreConfigLike;
  transcript: TranscriptEntry[];
  userMessage?: string;
  timeoutMs?: number;
};

const DEFAULT_PROVIDER = "openai";
const DEFAULT_MODEL = "gpt-4o-mini";
const OPENAI_BASE_URL = "https://api.openai.com";
const MAX_CONTEXT_MESSAGES = 24;

export async function* streamResponse(params: StreamingResponseParams): AsyncGenerator<string> {
  const { voiceConfig, coreConfig, transcript, userMessage, timeoutMs } = params;

  const modelRef = voiceConfig.responseModel || `${DEFAULT_PROVIDER}/${DEFAULT_MODEL}`;
  const slashIndex = modelRef.indexOf("/");
  const providerName = slashIndex === -1 ? DEFAULT_PROVIDER : modelRef.slice(0, slashIndex);
  const model = slashIndex === -1 ? modelRef : modelRef.slice(slashIndex + 1);

  const providerConfig = coreConfig.models?.providers?.[providerName];
  const baseUrl = resolveBaseUrl(providerName, providerConfig);
  const apiUrl = buildChatCompletionsUrl(baseUrl);
  const apiKey = resolveApiKey(providerName, providerConfig);
  const messages = buildMessages(transcript, voiceConfig.responseSystemPrompt, userMessage);

  if (messages.length === 0) {
    throw new Error("Unable to stream response: no messages to send");
  }

  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), timeoutMs ?? 30_000);
  timeout.unref?.();

  try {
    const response = await fetch(apiUrl, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${apiKey}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        model,
        messages,
        stream: true,
      }),
      signal: controller.signal,
    });

    if (!response.ok) {
      const errorBody = await response.text().catch(() => "");
      throw new Error(
        `Streaming response failed (${response.status} ${response.statusText})${
          errorBody ? `: ${errorBody}` : ""
        }`,
      );
    }

    if (!response.body) {
      throw new Error("Streaming response missing response body");
    }

    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";

    for (;;) {
      const { value, done } = await reader.read();
      if (done) {
        break;
      }

      buffer += decoder.decode(value, { stream: true });

      let newlineIndex = buffer.indexOf("\n");
      while (newlineIndex !== -1) {
        const line = buffer.slice(0, newlineIndex).trim();
        buffer = buffer.slice(newlineIndex + 1);

        if (line.startsWith("data:")) {
          const payload = line.slice(5).trim();
          if (payload === "[DONE]") {
            return;
          }

          if (payload) {
            try {
              const parsed = JSON.parse(payload) as StreamChunk;
              const content = extractDeltaText(parsed);
              if (content) {
                yield content;
              }
            } catch {
              // ignore malformed JSON lines
            }
          }
        }

        newlineIndex = buffer.indexOf("\n");
      }
    }
  } catch (error) {
    console.error(
      `[voice-call] streamResponse failed (provider=${providerName}, model=${model}, url=${apiUrl})`,
      error,
    );
    throw error;
  } finally {
    clearTimeout(timeout);
  }
}

type StreamChunk = {
  choices?: Array<{
    delta?: {
      content?:
        | string
        | Array<{
            type?: string;
            text?: string;
          }>;
    };
  }>;
};

function extractDeltaText(chunk: StreamChunk): string {
  const content = chunk.choices?.[0]?.delta?.content;
  if (!content) {
    return "";
  }
  if (typeof content === "string") {
    return content;
  }
  return content
    .map((part) => (part.type === "text" && typeof part.text === "string" ? part.text : ""))
    .join("");
}

function resolveBaseUrl(providerName: string, providerConfig?: Record<string, unknown>): string {
  const rawBaseUrl = providerConfig?.baseUrl;
  if (typeof rawBaseUrl === "string" && rawBaseUrl.trim()) {
    return rawBaseUrl.trim();
  }
  if (providerName === "openai") {
    return OPENAI_BASE_URL;
  }
  throw new Error(`Unable to stream response: missing baseUrl for provider "${providerName}"`);
}

function buildChatCompletionsUrl(baseUrl: string): string {
  const trimmed = baseUrl.trim().replace(/\/+$/, "");
  if (trimmed.endsWith("/v1")) {
    return `${trimmed}/chat/completions`;
  }
  return `${trimmed}/v1/chat/completions`;
}

function resolveApiKey(providerName: string, providerConfig?: Record<string, unknown>): string {
  const candidateKeys = ["apiKey", "key", "token"];
  for (const key of candidateKeys) {
    const value = providerConfig?.[key];
    if (typeof value === "string" && value.trim()) {
      return value.trim();
    }
  }

  const envKey = providerName.toUpperCase().replace(/[^A-Z0-9]/g, "_") + "_API_KEY";
  const envValue = process.env[envKey];
  if (envValue && envValue.trim()) {
    return envValue.trim();
  }

  if (providerName === "openai") {
    const openaiApiKey = process.env.OPENAI_API_KEY;
    if (openaiApiKey && openaiApiKey.trim()) {
      return openaiApiKey.trim();
    }
  }

  throw new Error(`Unable to stream response: missing API key for provider "${providerName}"`);
}

function buildMessages(
  transcript: TranscriptEntry[],
  systemPrompt?: string,
  userMessage?: string,
): ChatMessage[] {
  const messages: ChatMessage[] = [];

  if (systemPrompt?.trim()) {
    messages.push({ role: "system", content: systemPrompt.trim() });
  }

  const compactTranscript = compactTranscriptEntries(transcript);
  const contextWindow = compactTranscript.slice(-MAX_CONTEXT_MESSAGES);

  for (const entry of contextWindow) {
    const text = entry.text?.trim();
    if (!text) {
      continue;
    }
    messages.push({
      role: entry.speaker === "bot" ? "assistant" : "user",
      content: text,
    });
  }

  const trimmedUserMessage = userMessage?.trim();
  if (trimmedUserMessage) {
    const lastMessage = messages[messages.length - 1];
    if (!lastMessage || lastMessage.role !== "user" || lastMessage.content !== trimmedUserMessage) {
      messages.push({ role: "user", content: trimmedUserMessage });
    }
  }

  return messages;
}

function compactTranscriptEntries(transcript: TranscriptEntry[]): TranscriptEntry[] {
  const compact: TranscriptEntry[] = [];

  for (const entry of transcript) {
    const text = entry.text?.trim();
    if (!text) {
      continue;
    }

    const previous = compact[compact.length - 1];
    if (previous && previous.speaker === entry.speaker) {
      previous.text = `${previous.text} ${text}`.replace(/\s+/g, " ").trim();
      continue;
    }

    compact.push({
      speaker: entry.speaker,
      text,
    });
  }

  return compact;
}
