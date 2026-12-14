import { describe, it, expect } from 'vitest';
import {
  compilePhrase,
  compileSettings,
  isJunkTranscript,
  keywordRule,
  normalizeText,
  PreparedTranscript,
  presetRule,
  Vocab,
  withinOneEdit,
} from '../../../../src/services/alerts/matcher.js';

const settings = compileSettings();
const vocab = new Vocab([
  ['afa', 'automatic fire alarm'],
  ['mva', 'motor vehicle accident', 'car crash'],
  ['persons trapped', 'entrapment'],
]);

function matches(text: string, keyword: string, exact = false): boolean {
  const rule = keywordRule(keyword, exact, vocab)!;
  return new PreparedTranscript(text, settings).matchRules([rule]).length > 0;
}

describe('normalizeText', () => {
  it('lowercases, strips punctuation and joins spelt-out letters', () => {
    expect(normalizeText('A F A at the mall')).toBe('afa at the mall');
    expect(normalizeText('a.f.a. activated')).toBe('afa activated');
    expect(normalizeText('M.V.A, Pacific Hwy')).toBe('mva pacific hwy');
  });
  it('keeps a lone letter alone', () => {
    expect(normalizeText('unit a responding')).toBe('unit a responding');
  });
  it('turns number words into digits and vs into versus', () => {
    expect(normalizeText('Two vehicle, car vs pole')).toBe('2 vehicle car versus pole');
  });
  it('joins a lone letter with the number after it (road names)', () => {
    expect(normalizeText('crash on the M 5 near Ingleburn')).toBe('crash on the m5 near ingleburn');
    expect(normalizeText('M5 westbound')).toBe('m5 westbound');
  });
  it('joins apostrophes', () => {
    expect(normalizeText("isn't trapped")).toBe('isnt trapped');
  });
});

describe('abbreviations work both ways', () => {
  it('AFA matches "automatic fire alarm" and the reverse', () => {
    expect(matches('automatic fire alarm at the school', 'AFA')).toBe(true);
    expect(matches('responding to an AFA', 'automatic fire alarm')).toBe(true);
    expect(matches('A F A level 2', 'afa')).toBe(true);
  });
  it('MVA matches its long form and car crash', () => {
    expect(matches('motor vehicle accident on the M1', 'mva')).toBe(true);
    expect(matches('car crash near the roundabout', 'MVA')).toBe(true);
  });
  it('exact keywords skip the expansion', () => {
    expect(matches('automatic fire alarm', 'afa', true)).toBe(false);
    expect(matches('afa activated', 'afa', true)).toBe(true);
  });
});

describe('whole words only', () => {
  it('gsw does not match inside cogswell or kingswood', () => {
    expect(matches('unit at cogswell st', 'gsw')).toBe(false);
    expect(matches('kingswood', 'gsw')).toBe(false);
    expect(matches('gsw to the leg', 'gsw')).toBe(true);
  });
});

describe('phrases with gaps', () => {
  it('"persons trapped" matches "persons are trapped"', () => {
    expect(matches('we have persons are trapped in the vehicle', 'persons trapped')).toBe(true);
  });
  it('allows at most two extra words', () => {
    expect(matches('persons that we think are trapped', 'persons trapped')).toBe(false);
  });
  it('a synonym in the group matches too', () => {
    expect(matches('possible entrapment', 'persons trapped')).toBe(true);
  });
});

describe('typos in long words', () => {
  it('one wrong letter in a 7+ letter word still matches', () => {
    expect(matches('possible entrapmant', 'entrapment')).toBe(true);
    expect(matches('vehicle rollvoer', 'rollover')).toBe(true);
  });
  it('exact keywords do not tolerate typos', () => {
    expect(matches('possible entrapmant', 'entrapment', true)).toBe(false);
  });
  it('short words must be exact', () => {
    expect(matches('mvb on the highway', 'mva')).toBe(false);
  });
  it('withinOneEdit', () => {
    expect(withinOneEdit('entrapment', 'entrapmnt')).toBe(true);
    expect(withinOneEdit('entrapment', 'entrapmants')).toBe(false);
    expect(withinOneEdit('rollover', 'rollvoer')).toBe(true);
  });
});

describe('negation and false alarms', () => {
  it('"no persons trapped" does not match', () => {
    expect(matches('MVA, no persons trapped', 'persons trapped')).toBe(false);
    expect(matches('nil persons trapped', 'persons trapped')).toBe(false);
  });
  it('a later, un-negated mention still matches', () => {
    expect(matches('first car no persons trapped, second car persons trapped', 'persons trapped')).toBe(true);
  });
  it('false alarm cancels the whole transcript', () => {
    expect(matches('afa at the school, false alarm', 'afa')).toBe(false);
  });
  it('a keyword that is itself negative is taken literally', () => {
    expect(matches('no injuries reported', 'no injuries')).toBe(true);
  });
});

describe('junk transcripts', () => {
  it('flags Whisper filler and loops', () => {
    expect(isJunkTranscript(normalizeText('Thanks for watching!'))).toBe(true);
    expect(isJunkTranscript(normalizeText('you you you you you you you'))).toBe(true);
    expect(isJunkTranscript('')).toBe(true);
    expect(isJunkTranscript(normalizeText('MVA on the M4 persons trapped'))).toBe(false);
  });
  it('never matches junk', () => {
    expect(matches('thank you', 'thank you', true)).toBe(false);
  });
});

describe('presets', () => {
  it('expand their phrases through the vocab and report their label', () => {
    const rule = presetRule('Crash / MVA', ['mva'], vocab)!;
    const t = new PreparedTranscript('Car crash, Hume Hwy', settings);
    expect(t.matchRules([rule])).toEqual(['Crash / MVA']);
  });
  it('phrase keys keep fuzzy and exact apart', () => {
    expect(compilePhrase('afa', true)!.key).not.toBe(compilePhrase('afa', false)!.key);
  });
});
