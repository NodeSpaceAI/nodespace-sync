// The package-reference parser of scripts/pkg-resources/install-update, run on its own: the block
// between its begin and end markers is cut out of the script and sourced, so what runs here is the
// text the root-run step ships, not a copy.
import { afterAll, describe, expect, test } from 'bun:test';
import { writeFileSync } from 'fs';
import { join } from 'path';
import { RES, bash, cleanupAll, read, tmp } from './pkg-test-helpers';

afterAll(cleanupAll);

const SCRIPT = read(join(RES, 'install-update'));
const BLOCK = /^# --- pkg-ref parser: begin.*$([\s\S]*?)^# --- pkg-ref parser: end ---$/m.exec(SCRIPT)?.[0];

/** Runs `call` with the parser's functions defined. */
function parser(call: string, args: string[] = []) {
  expect(BLOCK).toBeDefined();
  return bash(`${BLOCK}\n${call}`, {}, args);
}

/** What pkg_ref_parse says about one tag: its output, or null when it refuses it. */
function parse(tag: string): string | null {
  const r = parser('pkg_ref_parse "$1"', [tag]);
  if (r.status === 0) return r.out;
  expect(r.out).toBe(''); // a refusal prints nothing, so nothing partial can be read from it
  return null;
}

describe('pkg_ref_parse', () => {
  test('reads the id and the version of a reference, in any attribute order', () => {
    expect(parse('<pkg-ref id="com.nodespace.sync.pkg"/>')).toBe('com.nodespace.sync.pkg\t\n');
    expect(parse('<pkg-ref id="com.nodespace.sync.pkg">')).toBe('com.nodespace.sync.pkg\t\n');
    expect(parse('<pkg-ref id="com.nodespace.sync.pkg" version="0.1.20" onConclusion="none" installKBytes="0" updateKBytes="0">')).toBe('com.nodespace.sync.pkg\t0.1.20\n');
    expect(parse('<pkg-ref version="0.1.20" id="a.b">')).toBe('a.b\t0.1.20\n');
    expect(parse('<pkg-ref  id="a.b"\tversion="1.0" />')).toBe('a.b\t1.0\n');
  });

  test('refuses every malformed tag, printing nothing', () => {
    const bad = [
      '',
      'pkg-ref id="a"',
      '<pkg-refs id="a">',
      '<pkg-ref>',
      '<pkg-ref >',
      '<pkg-ref/>',
      '<pkg-ref version="1.0">', // no id
      '<pkg-ref id="">', // empty id
      '<pkg-ref id="a" id="b">', // two ids
      '<pkg-ref id="a" version="1" version="2">', // two versions
      '<pkg-ref id=a>', // unquoted
      "<pkg-ref id='a'>", // single quotes
      '<pkg-ref id="a>', // unterminated value
      '<pkg-ref id="a" version>', // attribute with no value
      '<pkg-ref id="a"version="1">', // no space between attributes
      '<pkg-ref id="a" junk>', // stray text
      '<pkg-ref id="a" ="1">', // no name
      '<pkg-ref id="a" 1x="1">', // name must start with a letter
      '<pkg-ref id="a<b">', // markup in a value
      '<pkg-ref id="a&amp;b">',
      '<pkg-ref id="a" version="1"> trailing',
      '<pkg-ref id="a"//>',
      '<pkg-ref id="a" /',
      '<pkg-ref id="a"',
    ];
    for (const tag of bad) expect([tag, parse(tag)]).toEqual([tag, null]);
  });

  test('never panics on odd input: no output on a refusal, whatever the bytes', () => {
    for (const tag of ['<pkg-ref id="a" ' + '"'.repeat(50) + '>', '<pkg-ref ' + 'x="1" '.repeat(200) + '>', '<pkg-ref id="a\tb">']) {
      const r = parser('pkg_ref_parse "$1"', [tag]);
      if (r.status !== 0) expect(r.out).toBe('');
      expect(r.err).not.toContain('syntax error');
    }
  });
});

describe('pkg_ref_scan', () => {
  const scan = (text: string) => {
    const file = join(tmp('scan-'), 'Distribution');
    writeFileSync(file, text);
    return parser('pkg_ref_scan "$1"', [file]);
  };

  test("lists every reference of productbuild's Distribution", () => {
    const r = scan('<installer-gui-script>\n    <pkg-ref id="x.pkg"/>\n    <choice id="x.pkg"><pkg-ref id="x.pkg"/></choice>\n    <pkg-ref id="x.pkg" version="0.1.20" onConclusion="none">#c.pkg</pkg-ref>\n</installer-gui-script>\n');
    expect([r.status, r.out]).toEqual([0, 'x.pkg\t\nx.pkg\t\nx.pkg\t0.1.20\n']);
  });

  test('fails when any reference is malformed, one split across lines, or there is none', () => {
    for (const text of [
      '<pkg-ref id="x.pkg"/>\n<pkg-ref id="y.pkg" id="z">\n',
      '<pkg-ref id="x.pkg"/>\n<pkg-ref\n  id="y.pkg"/>\n', // the second would go unread
      '<pkg-ref id="x.pkg"/>\n<pkg-ref id="y.pkg"',
      '<installer-gui-script/>\n',
      '',
    ]) {
      expect([text, scan(text).status]).toEqual([text, 1]);
    }
  });
});
