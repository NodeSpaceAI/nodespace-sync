import { chmodSync, lstatSync, mkdirSync, statSync } from 'fs';
import { dirname, resolve } from 'path';

/** Removes trailing separators so the final component is examined as written, not through a link the slash would resolve. */
function stripTrailingSeparators(p: string): string {
  const stripped = p.replace(/\/+$/, '');
  return stripped === '' ? '/' : stripped;
}

/**
 * Refuses an existing ancestor of `dir` that another user (not root) owns, or that is a link such a user planted:
 * whoever owns an ancestor can rename or replace the directory after it was checked.
 */
function checkAncestors(dir: string, uid: number): void {
  for (let p = dirname(dir); ; p = dirname(p)) {
    let link;
    try { link = lstatSync(p); } catch { link = undefined; }
    if (link) {
      // A root-owned link (/tmp, /var on macOS) is the system's own; any other owner must be this user.
      if (link.isSymbolicLink() && link.uid !== 0 && link.uid !== uid) throw new Error(`${p}, a parent of ${dir}, is a symbolic link owned by another user; pick another --state-dir`);
      const target = statSync(p);
      if (!target.isDirectory()) throw new Error(`${p}, a parent of ${dir}, is not a directory; pick another --state-dir`);
      if (target.uid !== 0 && target.uid !== uid) throw new Error(`${p}, a parent of ${dir}, is owned by another user; pick another --state-dir`);
    }
    if (p === dirname(p)) return;
  }
}

/**
 * Creates the harness state directory (or accepts an existing one) and refuses anything but a real directory owned by this user,
 * under parents that only this user or root control. `uid` defaults to the current user.
 */
export function ensureStateDir(given: string, uid: number = process.getuid!()): void {
  const dir = stripTrailingSeparators(resolve(given));
  checkAncestors(dir, uid);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const st = lstatSync(dir);
  if (st.isSymbolicLink() || !st.isDirectory()) throw new Error(`${dir} is not a plain directory (a symbolic link or another file type); pick another --state-dir`);
  if (st.uid !== uid) throw new Error(`${dir} is owned by another user; pick another --state-dir`);
  chmodSync(dir, 0o700);
}
