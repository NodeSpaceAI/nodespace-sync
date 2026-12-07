import { describe, expect, test } from 'bun:test';
import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from 'fs';
import { tmpdir } from 'os';
import { join } from 'path';
import {
  assertAtPin,
  daemonProduct,
  generateConf,
  generateFiles,
  packageVersion,
  pinnedRev,
  renderPlist,
  stale,
  verifyCheckout,
} from './gen-sync-tauri-conf';

const A = 'a'.repeat(40);
const B = 'b'.repeat(40);
const pin = (rev: string) => `nodespace-core = { git = "https://github.com/NodeSpaceAI/nodespace-core.git", rev = "${rev}" }`;

const CORE_CONF = {
  productName: 'NodeSpace',
  version: '9.9.9',
  identifier: 'com.nodespace.desktop',
  build: { beforeBuildCommand: 'bun run build', frontendDist: '../build', devUrl: 'http://localhost:1422' },
  app: { security: { csp: "default-src 'self'" }, windows: [{ title: 'NodeSpace AI' }] },
  bundle: {
    macOS: { minimumSystemVersion: '14.0', infoPlist: 'Info.product.plist' },
    icon: ['icons/32x32.png', 'icons/icon.icns'],
    resources: ['resources/models/**/*', 'resources/skill/**/*'],
    externalBin: ['binaries/nodespaced', 'binaries/nodespace', 'binaries/nodespace-skill-installer'],
  },
};
const OVERLAY = { bundle: { macOS: { infoPlist: 'Info.sync.plist' } } };

describe('generateConf', () => {
  const gen = (overlay: object = OVERLAY) => generateConf({ coreConf: CORE_CONF, overlay, syncVersion: '0.1.0' });

  test('keeps core\'s sidecar entries, including the nodespaced one the Sync daemon takes over', () => {
    expect(gen().bundle.externalBin).toEqual(CORE_CONF.bundle.externalBin);
    expect(gen().bundle.resources).toEqual(CORE_CONF.bundle.resources);
  });
  test('keeps core\'s identifier and product name', () => {
    expect(gen().identifier).toBe('com.nodespace.desktop');
    expect(gen().productName).toBe('NodeSpace');
  });
  test('keeps the identifier and copies core\'s deep-link scheme, which no overlay restates', () => {
    const withLinks = { ...CORE_CONF, plugins: { 'deep-link': { desktop: { schemes: ['nodespace'] } } } };
    const c = generateConf({ coreConf: withLinks, overlay: OVERLAY, syncVersion: '0.1.0' });
    expect(c.identifier).toBe('com.nodespace.desktop');
    expect(c.plugins['deep-link']).toEqual({ desktop: { schemes: ['nodespace'] } });
  });
  test('takes the Sync version, the Sync plist and keeps the rest of the macOS block', () => {
    const c = gen();
    expect(c.version).toBe('0.1.0');
    expect(c.bundle.macOS).toEqual({ minimumSystemVersion: '14.0', infoPlist: 'Info.sync.plist' });
  });
  test('points the frontend at the core checkout, clears the build command, rewrites the icons', () => {
    const c = gen();
    expect(c.build.frontendDist).toBe('../.core/packages/desktop-app/build');
    expect(c.build.beforeBuildCommand).toBe('');
    expect(c.bundle.icon).toEqual([
      '../.core/packages/desktop-app/src-tauri/icons/32x32.png',
      '../.core/packages/desktop-app/src-tauri/icons/icon.icns',
    ]);
  });
  test('does not modify core\'s config object', () => {
    const before = JSON.stringify(CORE_CONF);
    gen();
    expect(JSON.stringify(CORE_CONF)).toBe(before);
  });
  test('appends to externalBin and resources without duplicating', () => {
    const c = gen({ bundle: { externalBin: ['binaries/extra', 'binaries/nodespace'], resources: ['resources/more/**/*'] } });
    expect(c.bundle.externalBin).toEqual([...CORE_CONF.bundle.externalBin, 'binaries/extra']);
    expect(c.bundle.resources).toEqual([...CORE_CONF.bundle.resources, 'resources/more/**/*']);
  });
  test('refuses any other array, and anything under app.security', () => {
    expect(() => gen({ bundle: { icon: ['x.png'] } })).toThrow('bundle.icon is not appendable');
    expect(() => gen({ app: { security: { csp: '*' } } })).toThrow('app.security');
  });
});

describe('the pin', () => {
  const manifests = (revs: string[]) => [{ path: 'Cargo.toml', text: revs.map(pin).join('\n') }];
  test('one revision across the manifests is the pin', () => {
    expect(pinnedRev(manifests([A, A, A]))).toBe(A);
  });
  test('disagreeing pins and no pins are refused', () => {
    expect(() => pinnedRev(manifests([A, B]))).toThrow('core pins disagree');
    expect(() => pinnedRev([{ path: 'x', text: 'nothing' }])).toThrow('no core pin');
  });
  test('a checkout whose HEAD is not the pin is refused', () => {
    expect(() => assertAtPin(B, A)).toThrow(`core checkout HEAD ${B} is not the pinned rev ${A}`);
    expect(() => assertAtPin(A, A)).not.toThrow();
  });
});

// A throwaway sync repo and a throwaway core repo, to run verifyCheckout and generateFiles end to end.
function fixture(syncRev: (coreHead: string) => string) {
  const core = mkdtempSync(join(tmpdir(), 'gen-core-'));
  const git = (...a: string[]) => {
    const p = Bun.spawnSync(['git', '-C', core, '-c', 'user.name=t', '-c', 'user.email=t@t', ...a], { stdout: 'pipe', stderr: 'pipe' });
    if (p.exitCode !== 0) throw new Error(p.stderr.toString());
    return p.stdout.toString().trim();
  };
  git('init', '-q');
  mkdirSync(join(core, 'packages/desktop-app/src-tauri'), { recursive: true });
  writeFileSync(join(core, 'packages/desktop-app/src-tauri/tauri.conf.json'), JSON.stringify(CORE_CONF));
  git('add', '.');
  git('commit', '-qm', 'core');
  const head = git('rev-parse', 'HEAD');
  const repo = mkdtempSync(join(tmpdir(), 'gen-sync-'));
  for (const d of ['nodespaced-sync/src', 'app']) mkdirSync(join(repo, d), { recursive: true });
  const rev = syncRev(head);
  writeFileSync(join(repo, 'Cargo.toml'), pin(rev) + '\n');
  writeFileSync(join(repo, 'nodespaced-sync/Cargo.toml'), pin(rev) + '\n');
  writeFileSync(join(repo, 'app/Cargo.toml'), `[package]\nname = "x"\nversion = "0.4.2"\n\n[dependencies]\n${pin(rev)}\n`);
  writeFileSync(join(repo, 'nodespaced-sync/src/main.rs'), 'const PRODUCT: &str = "sync";\n');
  writeFileSync(join(repo, 'app/tauri.overlay.json'), JSON.stringify(OVERLAY));
  return { core, repo, head };
}

describe('against real checkouts', () => {
  test('a checkout at the pin is accepted and generates both files', () => {
    const { core, repo, head } = fixture((h) => h);
    expect(verifyCheckout(repo, core)).toBe(head);
    const files = generateFiles(repo, core);
    expect(JSON.parse(files.conf).version).toBe('0.4.2');
    expect(files.plist).toContain('<key>NodeSpaceProduct</key>\n\t<string>sync</string>');
    expect(files.plist).toContain('<key>NodeSpaceCoreVersion</key>\n\t<string>9.9.9</string>');
  });
  test('a checkout at another revision is refused', () => {
    const { core, repo } = fixture(() => A);
    expect(() => verifyCheckout(repo, core)).toThrow('is not the pinned rev');
  });
  test('stale reports a committed file that differs, and a missing one; nothing when current', () => {
    const { core, repo } = fixture((h) => h);
    const files = generateFiles(repo, core);
    expect(stale(repo, files).join('\n')).toContain('app/tauri.conf.json does not exist');
    writeFileSync(join(repo, 'app/tauri.conf.json'), files.conf);
    writeFileSync(join(repo, 'app/Info.sync.plist'), files.plist);
    expect(stale(repo, files)).toEqual([]);
    writeFileSync(join(repo, 'app/tauri.conf.json'), files.conf.replace('"0.4.2"', '"0.0.1"'));
    const problems = stale(repo, files).join('\n');
    expect(problems).toContain('app/tauri.conf.json is not what core\'s config at the pin generates');
    expect(problems).toContain('line 3');
    expect(problems).toContain('0.0.1');
  });
});

describe('small readers', () => {
  test('package version comes from the [package] table only', () => {
    expect(packageVersion('[package]\nname = "a"\nversion = "1.2.3"\n[dependencies]\nx = { version = "9" }\n')).toBe('1.2.3');
    expect(() => packageVersion('[dependencies]\nversion = "1"\n')).toThrow('no [package] version');
  });
  test('the product is read from where the daemon defines it', () => {
    expect(daemonProduct('const PRODUCT: &str = "sync";')).toBe('sync');
    expect(() => daemonProduct('fn main() {}')).toThrow('PRODUCT');
  });
  test('the plist carries the product and the core version', () => {
    expect(renderPlist('sync', '0.3.4')).toMatch(/NodeSpaceProduct<\/key>\s*<string>sync<\/string>[\s\S]*NodeSpaceCoreVersion<\/key>\s*<string>0\.3\.4</);
  });
});

describe('the committed files', () => {
  test('are valid and carry the identity the design fixes', () => {
    const conf = JSON.parse(readFileSync(join(import.meta.dir, '../app/tauri.conf.json'), 'utf8'));
    expect(conf.identifier).toBe('com.nodespace.desktop');
    expect(conf.bundle.externalBin).toContain('binaries/nodespaced');
    expect(conf.bundle.macOS.infoPlist).toBe('Info.sync.plist');
    expect(conf.app.security.csp).toBeTruthy();
    expect(conf.build.removeUnusedCommands).not.toBe(true);
  });
});
