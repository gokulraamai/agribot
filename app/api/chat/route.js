export async function POST(req) {
  try {
    const { messages, system } = await req.json();

    // Convert messages from Anthropic format to Gemini format
    const geminiContents = messages.map((m) => ({
      role: m.role === "assistant" ? "model" : "user",
      parts: [{ text: m.content }],
    }));

    const systemInstruction = system
      ? { parts: [{ text: system }] }
      : undefined;

    const body = {
      contents: geminiContents,
      ...(systemInstruction && { system_instruction: systemInstruction }),
      generationConfig: {
        maxOutputTokens: 2048,
        temperature: 0.7,
      },
    };

    const model = "gemini-2.0-flash";
    const apiKey = process.env.GEMINI_API_KEY;
    const url = `https://generativelanguage.googleapis.com/v1beta/models/${model}:streamGenerateContent?alt=sse&key=${apiKey}`;

    const geminiRes = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });

    if (!geminiRes.ok) {
      const err = await geminiRes.json().catch(() => ({}));
      return Response.json(
        { error: err.error?.message || "Gemini API error" },
        { status: geminiRes.status }
      );
    }

    // Transform Gemini SSE stream → Anthropic-compatible SSE format
    // so the frontend needs zero changes
    const encoder = new TextEncoder();

    const transformed = new ReadableStream({
      async start(controller) {
        const reader = geminiRes.body.getReader();
        const decoder = new TextDecoder();

        try {
          while (true) {
            const { done, value } = await reader.read();
            if (done) break;

            const chunk = decoder.decode(value, { stream: true });
            for (const line of chunk.split("\n")) {
              if (!line.startsWith("data: ")) continue;
              const raw = line.slice(6).trim();
              if (!raw || raw === "[DONE]") continue;

              try {
                const evt = JSON.parse(raw);
                const text =
                  evt.candidates?.[0]?.content?.parts?.[0]?.text || "";
                if (!text) continue;

                // Emit in Anthropic content_block_delta format
                const anthropicEvt = JSON.stringify({
                  type: "content_block_delta",
                  delta: { type: "text_delta", text },
                });
                controller.enqueue(
                  encoder.encode(`data: ${anthropicEvt}\n\n`)
                );
              } catch {
                // skip malformed chunks
              }
            }
          }
        } finally {
          controller.close();
        }
      },
    });

    return new Response(transformed, {
      headers: {
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        Connection: "keep-alive",
      },
    });
  } catch (error) {
    return Response.json({ error: error.message }, { status: 500 });
  }
}
