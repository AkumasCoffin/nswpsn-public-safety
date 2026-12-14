/**
 * Keyword matching for per-user transcript alerts.
 *
 * Pure functions only: no DB, no network. The alert loop
 * (services/alerts/transcriptAlerts.ts) compiles every subscriber's keywords
 * and presets into one index and runs each new transcript through it once.
 *
 * What "smarter than a substring" means here, in the order a transcript meets it:
 *
 *   1. Cleanup. Lowercase, punctuation to spaces, number words to digits,
 *      "vs" to "versus", and a run of spelt-out letters joined up, so
 *      "A F A", "a.f.a." and "AFA" all become `afa` before anything compares.
 *   2. Junk. Whisper invents filler on near-silent audio ("thanks for
 *      watching"), or loops one word. Those transcripts never match.
 *   3. Abbreviations. A staff-curated list of equivalent terms. Any term a user
 *      types expands to its whole group, both ways: "AFA" also matches
 *      "automatic fire alarm" and the reverse. A keyword can opt out (exact).
 *   4. Gaps. "persons trapped" also matches "persons are trapped": up to
 *      PHRASE_GAP extra words between the words of a phrase.
 *   5. Typos. A word of FUZZY_MIN_LEN or more letters matches with one letter
 *      wrong, missing, extra or swapped ("entrapmant"). Short words and codes
 *      ("gsw", "mva") must match exactly, or they'd match everything.
 *   6. Negation. A hit preceded closely by a negator ("no persons trapped",
 *      "nil injuries") does not count. A cancel phrase anywhere in the same
 *      transcript ("false alarm", "disregard") cancels every hit in it.
 *
 * Matching is whole-word throughout: "gsw" never matches inside "cogswell".
 */

/** Extra words allowed between consecutive words of a phrase. */
export const PHRASE_GAP = 2;
/** Words at least this long tolerate one edit. */
export const FUZZY_MIN_LEN = 7;

const NUMBER_WORDS: Readonly<Record<string, string>> = {
  zero: '0', one: '1', two: '2', three: '3', four: '4', five: '5', six: '6',
  seven: '7', eight: '8', nine: '9', ten: '10', eleven: '11', twelve: '12',
  thirteen: '13', fourteen: '14', fifteen: '15', sixteen: '16',
  seventeen: '17', eighteen: '18', nineteen: '19', twenty: '20', thirty: '30',
  forty: '40', fifty: '50', sixty: '60', seventy: '70', eighty: '80', ninety: '90',
};

/** Single-word rewrites applied after punctuation is gone. */
const WORD_REWRITES: Readonly<Record<string, string>> = {
  vs: 'versus',
};

/**
 * Normalise a transcript or a keyword into space-separated tokens. Both sides
 * go through this, so whatever it does it does symmetrically.
 */
export function normalizeText(raw: string): string {
  const s = String(raw ?? '')
    .normalize('NFKD')
    .replace(/[̀-ͯ]/g, '')
    .toLowerCase()
    .replace(/&/g, ' and ')
    // Apostrophes join rather than split: "isn't" → "isnt", "o'clock" → "oclock".
    .replace(/['‘’`]/g, '')
    .replace(/[^a-z0-9]+/g, ' ')
    .trim();
  if (!s) return '';
  const raw_tokens = s.split(' ').map((t) => WORD_REWRITES[t] ?? NUMBER_WORDS[t] ?? t);
  // Join runs of two or more single letters: "a f a" → "afa", "m v a" → "mva".
  // A lone letter ("unit a") is left alone, unless a number follows it: road
  // names come out of Whisper as "M 5" as often as "M5".
  const out: string[] = [];
  let run: string[] = [];
  const flush = (): void => {
    if (run.length >= 2) out.push(run.join(''));
    else out.push(...run);
    run = [];
  };
  for (const t of raw_tokens) {
    if (t.length === 1 && t >= 'a' && t <= 'z') {
      run.push(t);
    } else {
      flush();
      out.push(t);
    }
  }
  flush();
  for (let i = 0; i < out.length - 1; i++) {
    if (/^[a-z]$/.test(out[i]!) && /^\d+$/.test(out[i + 1]!)) {
      out.splice(i, 2, out[i]! + out[i + 1]!);
    }
  }
  return out.join(' ');
}

export function tokenize(normalized: string): string[] {
  return normalized ? normalized.split(' ') : [];
}

// Whisper's known inventions on silence or noise. Compared against the WHOLE
// normalised transcript, so a real reception that happens to contain "thank
// you" is unaffected.
const HALLUCINATIONS: ReadonlySet<string> = new Set([
  'thanks for watching',
  'thank you for watching',
  'thank you so much for watching',
  'thanks for watching and see you next time',
  'please subscribe',
  'like and subscribe',
  'subscribe to my channel',
  'thank you',
  'thanks',
  'you',
  'bye',
  'okay',
  'ok',
  'music',
  'applause',
  'silence',
  'subtitles by the amara org community',
]);

/**
 * True when a normalised transcript is Whisper filler rather than speech: empty,
 * a known hallucination, or one word looped (≥ 6 words, one word ≥ 60 %).
 */
export function isJunkTranscript(normalized: string): boolean {
  if (!normalized) return true;
  if (HALLUCINATIONS.has(normalized)) return true;
  if (/^(subtitles|captions|transcribed) by\b/.test(normalized)) return true;
  const toks = tokenize(normalized);
  if (toks.length >= 6) {
    const counts = new Map<string, number>();
    let max = 0;
    for (const t of toks) {
      const n = (counts.get(t) ?? 0) + 1;
      counts.set(t, n);
      if (n > max) max = n;
    }
    if (max / toks.length >= 0.6) return true;
  }
  return false;
}

/** Optimal-string-alignment distance, capped: returns early once > 1. */
export function withinOneEdit(a: string, b: string): boolean {
  if (a === b) return true;
  const la = a.length;
  const lb = b.length;
  if (Math.abs(la - lb) > 1) return false;
  if (la === lb) {
    // One substitution, or one adjacent swap.
    let i = 0;
    while (i < la && a[i] === b[i]) i++;
    if (i === la) return true;
    if (a.slice(i + 1) === b.slice(i + 1)) return true; // substitution
    return i + 1 < la && a[i] === b[i + 1] && a[i + 1] === b[i] && a.slice(i + 2) === b.slice(i + 2);
  }
  // One insertion / deletion.
  const [s, l] = la < lb ? [a, b] : [b, a];
  let i = 0;
  while (i < s.length && s[i] === l[i]) i++;
  return s.slice(i) === l.slice(i + 1);
}

export interface Phrase {
  /** Normalised phrase text, also its identity in an index. */
  key: string;
  toks: string[];
  /** Whether one-edit tolerance applies to its long words. */
  fuzzy: boolean;
}

export function compilePhrase(text: string, fuzzy = true): Phrase | null {
  const key = normalizeText(text);
  if (!key) return null;
  return { key: (fuzzy ? '' : '=') + key, toks: tokenize(key), fuzzy };
}

function tokenMatches(want: string, got: string, fuzzy: boolean): boolean {
  if (want === got) return true;
  if (!fuzzy || want.length < FUZZY_MIN_LEN) return false;
  // Never let a number fuzz into another number ("10" vs "100").
  if (/\d/.test(want) || /\d/.test(got)) return false;
  return withinOneEdit(want, got);
}

export interface MatcherSettings {
  negators: ReadonlySet<string>;
  /** Words before a hit that are checked for a negator. */
  negationWindow: number;
  /** Normalised phrases; any one of them in a transcript cancels all its hits. */
  cancelPhrases: Phrase[];
}

export const DEFAULT_NEGATORS = [
  'no', 'not', 'nil', 'negative', 'without', 'nothing', 'none', 'neg',
  'isnt', 'wasnt', 'arent', 'werent', 'dont', 'doesnt', 'didnt', 'never',
];
export const DEFAULT_CANCEL_PHRASES = [
  'false alarm', 'disregard', 'cancel that', 'no longer required',
  'nothing found', 'nothing showing', 'no trace',
];

export function compileSettings(input?: {
  negators?: readonly string[];
  negation_window?: number;
  cancel_phrases?: readonly string[];
}): MatcherSettings {
  const negators = new Set(
    (input?.negators ?? DEFAULT_NEGATORS).map((n) => normalizeText(n)).filter((n) => n && !n.includes(' ')),
  );
  const win = Number.isFinite(input?.negation_window) ? Number(input!.negation_window) : 3;
  const cancelPhrases = (input?.cancel_phrases ?? DEFAULT_CANCEL_PHRASES)
    .map((p) => compilePhrase(p, false))
    .filter((p): p is Phrase => p !== null);
  return { negators, negationWindow: Math.max(0, Math.min(6, Math.trunc(win))), cancelPhrases };
}

/**
 * Every place `p` occurs in `toks`, as [start, end] token indexes. A phrase's
 * words must appear in order, each within PHRASE_GAP words of the last; the
 * first word anchors each occurrence.
 */
export function phraseOccurrences(toks: readonly string[], p: Phrase): Array<[number, number]> {
  const out: Array<[number, number]> = [];
  const n = p.toks.length;
  if (n === 0) return out;
  for (let i = 0; i < toks.length; i++) {
    if (!tokenMatches(p.toks[0]!, toks[i]!, p.fuzzy)) continue;
    let pos = i;
    let ok = true;
    for (let k = 1; k < n && ok; k++) {
      ok = false;
      const limit = Math.min(toks.length - 1, pos + 1 + PHRASE_GAP);
      for (let j = pos + 1; j <= limit; j++) {
        if (tokenMatches(p.toks[k]!, toks[j]!, p.fuzzy)) {
          pos = j;
          ok = true;
          break;
        }
      }
    }
    if (ok) out.push([i, pos]);
  }
  return out;
}

/** True if the transcript holds `p` at least once without a negator just before it. */
export function phraseHits(toks: readonly string[], p: Phrase, s: MatcherSettings): boolean {
  // A keyword that is itself negative ("no injuries") is taken at its word.
  const selfNegative = s.negators.has(p.toks[0]!);
  for (const [start] of phraseOccurrences(toks, p)) {
    if (selfNegative || s.negationWindow === 0) return true;
    let negated = false;
    for (let j = Math.max(0, start - s.negationWindow); j < start; j++) {
      if (s.negators.has(toks[j]!)) {
        negated = true;
        break;
      }
    }
    if (!negated) return true;
  }
  return false;
}

export function isCancelled(toks: readonly string[], s: MatcherSettings): boolean {
  return s.cancelPhrases.some((p) => phraseOccurrences(toks, p).length > 0);
}

/**
 * Abbreviation / synonym groups. Each group is a list of equivalent terms; a
 * term found in a group expands to every term in it.
 */
export class Vocab {
  private readonly byTerm = new Map<string, string[]>();

  constructor(groups: ReadonlyArray<readonly string[]>) {
    for (const g of groups) {
      const terms = [...new Set(g.map((t) => normalizeText(t)).filter(Boolean))];
      if (terms.length < 2) continue;
      for (const t of terms) {
        // A term in two groups gets the union of both.
        const prev = this.byTerm.get(t);
        this.byTerm.set(t, prev ? [...new Set([...prev, ...terms])] : terms);
      }
    }
  }

  /** The normalised term plus everything equivalent to it. */
  expand(term: string): string[] {
    const n = normalizeText(term);
    if (!n) return [];
    return this.byTerm.get(n) ?? [n];
  }
}

/** A thing a user alerts on: a keyword they typed, or a preset they ticked. */
export interface Rule {
  /** Shown in the push as what matched. */
  label: string;
  phrases: Phrase[];
}

export function keywordRule(keyword: string, exact: boolean, vocab: Vocab): Rule | null {
  const terms = exact ? [normalizeText(keyword)].filter(Boolean) : vocab.expand(keyword);
  const phrases = terms
    .map((t) => compilePhrase(t, !exact))
    .filter((p): p is Phrase => p !== null);
  if (phrases.length === 0) return null;
  return { label: keyword.trim(), phrases };
}

export function presetRule(label: string, phrases: readonly string[], vocab: Vocab): Rule | null {
  const terms = new Set<string>();
  for (const p of phrases) for (const t of vocab.expand(p)) terms.add(t);
  const compiled = [...terms].map((t) => compilePhrase(t, true)).filter((p): p is Phrase => p !== null);
  if (compiled.length === 0) return null;
  return { label, phrases: compiled };
}

/**
 * One transcript, prepared once and matched against many rules. Phrase results
 * are memoised, so a phrase shared by fifty subscribers is checked once.
 */
export class PreparedTranscript {
  readonly normalized: string;
  readonly toks: string[];
  readonly junk: boolean;
  readonly cancelled: boolean;
  private readonly memo = new Map<string, boolean>();

  constructor(text: string, private readonly settings: MatcherSettings) {
    this.normalized = normalizeText(text);
    this.toks = tokenize(this.normalized);
    this.junk = isJunkTranscript(this.normalized);
    this.cancelled = !this.junk && isCancelled(this.toks, settings);
  }

  hits(p: Phrase): boolean {
    if (this.junk || this.cancelled) return false;
    let r = this.memo.get(p.key);
    if (r === undefined) {
      r = phraseHits(this.toks, p, this.settings);
      this.memo.set(p.key, r);
    }
    return r;
  }

  /** Labels of the rules that hit. */
  matchRules(rules: readonly Rule[]): string[] {
    const out: string[] = [];
    for (const r of rules) if (r.phrases.some((p) => this.hits(p))) out.push(r.label);
    return out;
  }
}
