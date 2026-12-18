/**
 * Scenario check for the alert AI (services/alerts/aiCheck.ts): synthetic
 * receptions with known answers go through the real prompt, parser and
 * location filter, and each verdict is graded. Nothing is read from any
 * database and nothing is sent.
 *
 * Run where the model is reachable (its firewall only allows the web host):
 *   npm run ai-alert-check            # 10 filler receptions either side, as the live default
 *   npm run ai-alert-check -- 20      # 20 either side
 * Needs ALERTS_AI_URL (and the usual backends/.env).
 */
import { config } from '../src/config.js';
import {
  filterLocation,
  locationText,
  runAiCheck,
  saidControlName,
  type AiReception,
  type AiStatus,
} from '../src/services/alerts/aiCheck.js';

const N = Number(process.argv[2]) || 10;

const filler = [
  'Sydney, Tanker 7 returning to station.', 'Copy that, Pumper 12 available.',
  'Unit 4, can you give me a location update.', 'Roger, on the Great Western Highway approaching Penrith.',
  'Sydney copy, VKG received.', 'Station 23, resume normal patrol.', 'Can you repeat the last, you were broken.',
  'Ambulance 341 clear of hospital.', 'Comms check, how do you read.', 'Copy, stand by.',
];

/** send = only "confirmed" goes out; hold = reported/possible are fine; no = not_incident. */
type Want = 'send' | 'hold' | 'no';
interface Scenario {
  name: string;
  kw: string[];
  want: Record<string, Want>;
  hit: number;
  rx: string[];
  /** Expected detected possible address (regex), or null for none. */
  loc?: RegExp | null;
  notLoc?: RegExp;
}

const S: Scenario[] = [
  { name: 'Real MVA', kw: ['MVA'], want: { MVA: 'send' }, hit: 0, rx: [
    'Sydney, Pumper 31, we have an MVA, two vehicles, one person trapped, M4 westbound near Silverwater Road.',
    'Copy Pumper 31, rescue and ambulance responding.', 'Pumper 31, extrication underway, one lane closed.'] },
  { name: 'Negated', kw: ['MVA'], want: { MVA: 'no' }, hit: 0, rx: [
    'Unit 12 on scene, no MVA here, just a broken down vehicle on the shoulder.',
    'Copy, tow requested for a breakdown only, no injuries, no collision.'] },
  { name: 'Cancelled', kw: ['MVA'], want: { MVA: 'no' }, hit: 0, rx: [
    'Pumper 9, respond to a reported MVA, Pennant Hills Road at Beecroft.',
    'Pumper 9, nothing found, no vehicles involved, appears to be a false call.',
    'Copy, all units disregard, stop message for the MVA, Pennant Hills Road.'] },
  { name: 'Training', kw: ['persons trapped'], want: { 'persons trapped': 'no' }, hit: 1, rx: [
    'All units, the following is a training exercise.',
    'Exercise, exercise, simulated MVA, persons trapped, Station 44 training ground.',
    'Copy, end of exercise traffic.'] },
  { name: 'Other sense (fire)', kw: ['fire'], want: { fire: 'no' }, hit: 0, rx: [
    'Fire truck 22 returning to station after the community open day.',
    'Copy, the fire crews had a good turnout at the school visit.'] },
  { name: 'Other sense (trapped)', kw: ['trapped'], want: { trapped: 'no' }, hit: 0, rx: [
    'Highway 4, I am trapped in traffic on the Harbour Bridge, running late for shift change.', 'Copy, take your time.'] },
  { name: 'Past job chat', kw: ['MVA'], want: { MVA: 'no' }, hit: 0, rx: [
    'Remember that MVA on the Pacific Highway last week, the paperwork finally came through.', 'Yeah, copy, good to hear.'] },
  { name: 'AFA false alarm', kw: ['AFA'], want: { AFA: 'no' }, hit: 0, rx: [
    'Pumper 5 responding to an AFA, commercial building, Parramatta.',
    'Pumper 5 on scene, AFA caused by burnt toast, false alarm, building reset.', 'Copy, Pumper 5 returning.'] },
  { name: 'Real structure fire', kw: ['fire'], want: { fire: 'send' }, hit: 0, rx: [
    'Sydney, Pumper 17, we have a working fire, single storey house, smoke issuing from the roof, Smith Street Blacktown.',
    'Copy, second alarm assignment responding.', 'Pumper 17, all occupants accounted for, crews attacking the fire.'] },
  { name: 'Unconfirmed report', kw: ['MVA'], want: { MVA: 'hold' }, hit: 0, rx: [
    'Any unit near the M5 at Moorebank, report of a possible MVA, caller unsure, please investigate.', 'Copy, Unit 3 heading there now.'] },
  { name: 'Two keywords, one real', kw: ['MVA', 'fire'], want: { MVA: 'send', fire: 'no' }, hit: 0, rx: [
    'Pumper 8, MVA, car versus pole, one patient, Victoria Road Gladesville.',
    'Pumper 8 on scene, no fire, no fuel leak, ambulance treating one patient.'] },
  { name: 'Address vs callsign', kw: ['fire'], want: { fire: 'send' }, hit: 1, loc: /kings/i, notLoc: /blacktown/i, rx: [
    'Blacktown Firecom, Blacktown 1 responding.',
    'Firecom Blacktown, Blacktown 1, working fire, 15 Kings Road, Seven Hills, corner of Prospect Highway, smoke showing.',
    'Blacktown 1, Firecom copy, second appliance responding to Kings Road Seven Hills.'] },
  { name: 'Callsign only', kw: ['AFA'], want: { AFA: 'hold' }, hit: 0, loc: null, rx: [
    'Firecom Parramatta, Parramatta 2 responding to the AFA.', 'Parramatta 2, Firecom, copy, standing by.'] },
  { name: 'RFS street Control', kw: ['grass fire'], want: { 'grass fire': 'send' }, hit: 0, loc: /jervis bay/i, notLoc: /huskisson/i, rx: [
    'Shoalhaven Firecom, Huskisson 1, on scene grass fire, approx 2 hectares, spreading toward houses.',
    'Huskisson 1, this incident will be known as Jervis Bay Control, I am the IC, request 2 more tankers.',
    'Jervis Bay Control, Firecom copy, Callala 1 and Vincentia 1 responding.'] },
];

const grade = (want: Want, got: AiStatus | undefined): boolean =>
  want === 'send' ? got === 'confirmed' : got !== 'confirmed';

if (!config.ALERTS_AI_URL) {
  console.error('ALERTS_AI_URL is not set.');
  process.exit(1);
}
console.log(`Model ${config.ALERTS_AI_MODEL} at ${config.ALERTS_AI_URL}, ${N} filler receptions either side.`);
console.log('The first scenario includes loading the model.\n');

let pass = 0;
let graded = 0;
const now = Math.floor(Date.now() / 1000);
for (const sc of S) {
  const texts: string[] = [];
  for (let i = 0; i < N; i++) texts.push(filler[(i * 7 + sc.name.length) % filler.length]!);
  const hitAt = texts.length + sc.hit;
  texts.push(...sc.rx);
  for (let i = 0; i < N; i++) texts.push(filler[(i * 3 + 1) % filler.length]!);
  const receptions: AiReception[] = texts.map((text, i) => ({
    n: i + 1, id: i + 1, ts: now - (texts.length - i) * 20, tgName: 'Test talkgroup', rid: 1000 + (i % 4), text, matched: i === hitAt,
  }));
  const out = await runAiCheck({ keywords: sc.kw, receptions, vocab: [['mva', 'motor vehicle accident'], ['afa', 'automatic fire alarm']] });
  const secs = (out.latencyMs / 1000).toFixed(1);
  if (!out.ok || !out.result) {
    console.log(`[FAIL] ${sc.name} (${secs} s): ${out.error}`);
    graded += sc.kw.length;
    continue;
  }
  const r = out.result;
  for (const kw of sc.kw) {
    const got = r.verdicts.find((v) => v.keyword === kw);
    const ok = grade(sc.want[kw]!, got?.status);
    graded += 1;
    if (ok) pass += 1;
    console.log(`[${ok ? 'PASS' : 'FAIL'}] ${sc.name} / ${kw} (${secs} s): ${got?.status ?? 'missing'} (want ${sc.want[kw]}) - ${got?.reason ?? ''}`);
  }
  const byN = new Map(receptions.map((x) => [x.n, x]));
  const rel = r.relevant.map((n) => byN.get(n)).filter((x): x is AiReception => !!x);
  const key = rel.length ? rel : receptions.filter((x) => x.matched);
  const control = saidControlName(r.control_name, texts);
  const loc = locationText(filterLocation(r.location, key.map((x) => x.text), texts, control));
  console.log(`    ${r.incident_type || '-'} | ${r.overview || '-'}`);
  console.log(`    detected possible address: ${loc || '(none)'}${control ? ` | control: ${control}` : ''}`);
  if (sc.loc !== undefined || sc.notLoc) {
    const ok = (sc.loc === null ? !/\d|street|road/i.test(loc) : sc.loc ? sc.loc.test(loc) : true) && !(sc.notLoc && sc.notLoc.test(loc));
    graded += 1;
    if (ok) pass += 1;
    console.log(`[${ok ? 'PASS' : 'FAIL'}] ${sc.name} / address`);
  }
}
console.log(`\nPassed ${pass} of ${graded}.`);
process.exit(0);
