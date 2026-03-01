export type ChatMessage = {
  role: "system" | "user" | "assistant";
  content: string;
};

export type StreamingResponseParams = {
  apiUrl: string;
  apiKey: string;
  model: string;
  messages: ChatMessage[];
  systemPrompt?: string;
};

export async function* streamResponse(
  params: StreamingResponseParams,
): AsyncGenerator<string> {
  const { apiUrl, apiKey, model, messages, systemPrompt } = params;

  const payloadMessages = systemPrompt
    ? [{ role: "system" as const, content: systemPrompt }, ...messages]
    : messages;

  const response = await fetch(apiUrl, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${apiKey}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      model,
      messages: payloadMessages,
      stream: true,
    }),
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
            const parsed = JSON.parse(payload) as {
              choices?: Array<{ delta?: { content?: string } }>;
            };
            const content = parsed.choices?.[0]?.delta?.content;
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
}
