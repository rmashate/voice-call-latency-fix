import { describe, expect, it } from "vitest";
import { SentenceChunker } from "./sentence-chunker.js";

describe("SentenceChunker", () => {
  it("batches short sentences until minimum chunk length", () => {
    const chunker = new SentenceChunker();
    const chunks = chunker.feed("Hello world. How are you? Great!");
    expect(chunks).toEqual([]);
    expect(chunker.flush()).toBe("Hello world. How are you? Great!");
  });

  it("force-splits long lines without sentence boundaries", () => {
    const chunker = new SentenceChunker(80, { minLength: 80 });
    const text =
      "This is a long streaming line that should be force split near the limit to avoid latency";
    const chunks = chunker.feed(text);
    expect(chunks.length).toBe(1);
    expect(chunks[0].length).toBeLessThanOrEqual(80);
    const tail = chunker.flush();
    expect(tail).toBeTruthy();
  });

  it("does not split on abbreviations", () => {
    const chunker = new SentenceChunker(240, { minLength: 10 });
    const chunks = chunker.feed("Dr. Smith is here. Hi.");
    expect(chunks).toEqual(["Dr. Smith is here.", "Hi."]);
  });

  it("flushes after max sentence count when chunks stay short", () => {
    const chunker = new SentenceChunker(500, { minLength: 500, maxSentences: 3 });
    const chunks = chunker.feed("One. Two. Three. Four.");
    expect(chunks).toEqual(["One. Two. Three."]);
    expect(chunker.flush()).toBe("Four.");
  });

  it("ignores empty or whitespace input", () => {
    const chunker = new SentenceChunker();
    expect(chunker.feed("")).toEqual([]);
    expect(chunker.feed("   ")).toEqual([]);
    expect(chunker.flush()).toBeNull();
  });

  it("flushes remaining buffer", () => {
    const chunker = new SentenceChunker();
    expect(chunker.feed("No punctuation yet")).toEqual([]);
    expect(chunker.flush()).toBe("No punctuation yet");
    expect(chunker.flush()).toBeNull();
  });
});
