import { expect, test } from 'bun:test';
import { nameParts } from '../src/lib/nameBreaks';

// A name is snake_case and a namespace joins names with dots: neither has a
// hyphen to wrap at, so a long one held its column wide. nameParts gives the
// places a line may break, after each `_` and `.`, and nowhere else; the
// parts always join back to the name.
const cases: ReadonlyArray<{ name: string; want: string[] }> = [
	{ name: 'default', want: ['default'] },
	{ name: 'floor_held_mjx3k2a1', want: ['floor_', 'held_', 'mjx3k2a1'] },
	{ name: 'team_a.prod', want: ['team_', 'a.', 'prod'] },
	{ name: 'team_a.prod_eu_west', want: ['team_', 'a.', 'prod_', 'eu_', 'west'] },
	{ name: 'a__b', want: ['a_', '_', 'b'] },
	{ name: 'a._b', want: ['a.', '_', 'b'] },
	{ name: 'a_', want: ['a_'] },
	{ name: '_a', want: ['_', 'a'] },
	{ name: '', want: [''] }
];

for (const { name, want } of cases) {
	test(`nameParts(${JSON.stringify(name)})`, () => {
		expect(nameParts(name)).toEqual(want);
		expect(nameParts(name).join('')).toBe(name);
	});
}
