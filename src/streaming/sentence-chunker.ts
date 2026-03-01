const DEFAULT_MIN_LENGTH = 80;
const DEFAULT_MAX_LENGTH = 240;
const DEFAULT_MAX_SENTENCES = 3;

const ABBREVIATIONS = new Set([
  "mr",
  "mrs",
  "ms",
  "dr",
  "st",
  "sr",
  "jr",
  "prof",
  "gen",
  "rep",
  "sen",
  "gov",
  "lt",
  "col",
  "sgt",
  "capt",
  "mt",
  "ft",
  "etc",
  "e.g",
  "i.e",
  "u.s",
  "u.k",
]);

export class SentenceChunker {
  private buffer = "";
  private readonly minLength: number;
  private readonly maxLength: number;
  private readonly maxSentences: number;

  constructor(
    maxLength = DEFAULT_MAX_LENGTH,
    options: {
      minLength?: number;
      maxSentences?: number;
    } = {},
  ) {
    this.minLength = Math.max(1, options.minLength ?? DEFAULT_MIN_LENGTH);
    this.maxLength = maxLength;
    this.maxSentences = Math.max(1, options.maxSentences ?? DEFAULT_MAX_SENTENCES);
  }

  feed(text: string): string[] {
    if (!text) {
      return [];
    }

    this.buffer += text;
    const chunks: string[] = [];

    while (this.buffer) {
      const boundaryIndex = this.findSentenceBoundary();
      if (boundaryIndex !== -1) {
        const sentence = this.buffer.slice(0, boundaryIndex + 1).trim();
        this.buffer = this.buffer.slice(boundaryIndex + 1).trimStart();
        if (sentence) {
          chunks.push(sentence);
        }
        continue;
      }

      const forced = this.forceSplit();
      if (forced) {
        chunks.push(forced);
        continue;
      }

      break;
    }

    return chunks;
  }

  flush(): string | null {
    const remaining = this.buffer.trim();
    this.buffer = "";
    return remaining ? remaining : null;
  }

  private findSentenceBoundary(): number {
    const boundaryRegex = /[.!?](?=\s|$)/g;
    const boundaryIndexes: number[] = [];
    let match: RegExpExecArray | null;

    while ((match = boundaryRegex.exec(this.buffer))) {
      const index = match.index;
      if (!this.isAbbreviation(index)) {
        boundaryIndexes.push(index);
      }
    }

    if (boundaryIndexes.length === 0) {
      return -1;
    }

    const maxCandidate = boundaryIndexes.filter((index) => index + 1 <= this.maxLength);

    if (this.buffer.length >= this.minLength && maxCandidate.length > 0) {
      return maxCandidate[maxCandidate.length - 1];
    }

    if (boundaryIndexes.length >= this.maxSentences) {
      return boundaryIndexes[this.maxSentences - 1];
    }

    if (this.buffer.length > this.maxLength) {
      if (maxCandidate.length > 0) {
        return maxCandidate[maxCandidate.length - 1];
      }
      return boundaryIndexes[0];
    }

    return -1;
  }

  private isAbbreviation(boundaryIndex: number): boolean {
    const word = this.getWordBefore(boundaryIndex);
    if (!word) {
      return false;
    }
    return ABBREVIATIONS.has(word.toLowerCase());
  }

  private getWordBefore(boundaryIndex: number): string {
    for (let i = boundaryIndex - 1; i >= 0; i--) {
      if (/\s/.test(this.buffer[i])) {
        const token = this.buffer.slice(i + 1, boundaryIndex + 1);
        return token.replace(/[.!?]+$/, "");
      }
    }
    return this.buffer.slice(0, boundaryIndex + 1).replace(/[.!?]+$/, "");
  }

  private forceSplit(): string | null {
    if (this.buffer.length <= this.maxLength) {
      return null;
    }

    const limit = Math.min(this.maxLength, this.buffer.length);
    let splitAt = -1;
    for (let i = limit; i >= 0; i--) {
      if (/\s/.test(this.buffer[i])) {
        splitAt = i;
        break;
      }
    }

    if (splitAt <= 0) {
      return null;
    }

    const chunk = this.buffer.slice(0, splitAt).trim();
    this.buffer = this.buffer.slice(splitAt).trimStart();
    return chunk || null;
  }
}
