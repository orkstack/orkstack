// The version OrkStack last released, read from CHANGELOG.md at build time, so
// the page never names a release that has not happened.
import { readOrkstack } from './orkstack.ts';

const changelog = readOrkstack('CHANGELOG.md');
const m = /^## \[(\d+\.\d+\.\d+)\]/m.exec(changelog);
if (!m) throw new Error('CHANGELOG.md names no released version');

export const releasedVersion: string = m[1];
