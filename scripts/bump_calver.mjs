#!/usr/bin/env node
/**
 * CalVer (https://calver.org/) version bumper for herdr-molly-relay.
 *
 * Synchronized with Molly Herdr (molly-herdr):
 *   - RelayVersion : YYYY.0M.0D.MICRO  (e.g. 2026.12.29.1 -> 2026.12.29.2 -> 2026.12.30.1)
 *   - Git Tag      : vYYYY.0M.0D.MICRO (e.g. v2026.12.29.1)
 *
 * Usage:
 *   node scripts/bump_calver.mjs            # Bump to today's next CalVer micro release
 *   node scripts/bump_calver.mjs --dry-run  # Preview next version without writing files
 */
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const dryRun = process.argv.includes('--dry-run');
const protocolGoPath = path.join(root, 'internal/protocol/protocol.go');

const raw = fs.readFileSync(protocolGoPath, 'utf8');
const curMatch = /RelayVersion\s*=\s*"([^"]+)"/.exec(raw);
const curVersion = curMatch ? curMatch[1] : '';

const now = new Date();
const yyyy = String(now.getFullYear());
const mm = String(now.getMonth() + 1).padStart(2, '0');
const dd = String(now.getDate()).padStart(2, '0');
const todayPrefix = `${yyyy}.${mm}.${dd}`;

let nextMicro = 1;
const calverMatch = /^(\d{4}\.\d{2}\.\d{2})\.(\d+)$/.exec(curVersion);
if (calverMatch && calverMatch[1] === todayPrefix) {
  nextMicro = Number(calverMatch[2]) + 1;
}
if (nextMicro > 99) {
  throw new Error(`CalVer daily micro limit (99) exceeded for ${todayPrefix}`);
}

const nextVersion = `${todayPrefix}.${nextMicro}`;
const nextTag = `v${nextVersion}`;

if (dryRun) {
  console.log(JSON.stringify({ previous: curVersion, next: nextVersion, tag: nextTag }, null, 2));
  process.exit(0);
}

const updated = raw.replace(/RelayVersion\s*=\s*"[^"]+"/, `RelayVersion  = "${nextVersion}"`);
fs.writeFileSync(protocolGoPath, updated, 'utf8');
console.log(`CalVer bumped: ${curVersion} -> ${nextVersion} (tag: ${nextTag})`);
