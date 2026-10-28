import { chmodSync, lstatSync, mkdirSync } from 'fs';

/** Creates the harness state directory (or accepts an existing one) and refuses anything but a real directory owned by this user. */
export function ensureStateDir(dir: string): void {
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const st = lstatSync(dir);
  if (st.isSymbolicLink() || !st.isDirectory()) throw new Error(`${dir} is not a plain directory (a symbolic link or another file type); pick another --state-dir`);
  if (st.uid !== process.getuid!()) throw new Error(`${dir} is owned by another user; pick another --state-dir`);
  chmodSync(dir, 0o700);
}
