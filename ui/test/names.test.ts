import { expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import * as rules from '../src/lib/names.gen';
import { loginHref } from '../src/lib/signin';
import { validateNamespaceForm, type NamespaceFormValues } from '../src/lib/namespaceRules';
import { SCOPE_SLUG_PATTERN, SCOPE_NAMESPACE_PATTERN } from '../src/lib/webhooks';
import { nameQuery } from '../src/lib/palette/commands';

// The generated rules and the Go ones check one table (pkg/names/testdata/vectors.json).
type Vector = { rule: string; accept: string[]; refuse: string[] };
const vectors: Vector[] = JSON.parse(readFileSync(`${import.meta.dir}/../../pkg/names/testdata/vectors.json`, 'utf8'));

test('the table names every generated rule', () => {
	const generated = Object.keys(rules).filter((k) => typeof (rules as Record<string, unknown>)[k] === 'object').sort();
	expect(vectors.map((v) => v.rule).sort()).toEqual(generated);
});

for (const v of vectors) {
	test(`rule ${v.rule}: accepts and refuses what Go does`, () => {
		const rule = (rules as unknown as Record<string, rules.NameRule>)[v.rule];
		expect(rule === undefined).toBe(false);
		for (const s of v.accept) expect([s.slice(0, 40), rules.matches(rule, s)]).toEqual([s.slice(0, 40), true]);
		for (const s of v.refuse) expect([s.slice(0, 40), rules.matches(rule, s)]).toEqual([s.slice(0, 40), false]);
	});
}

test('a dotted namespace passes the namespace form, a dotted pool does not', () => {
	const form = (over: Partial<NamespaceFormValues>): NamespaceFormValues => ({ name: 'ops', defaultPool: '', allowedPools: [], ...over });
	for (const name of ['team_a.prod', 'a.json']) expect(validateNamespaceForm(form({ name })).name).toBeUndefined();
	for (const name of ['a..b', 'a-b', '.a', 'a.']) expect(validateNamespaceForm(form({ name })).name !== undefined).toBe(true);
	expect(validateNamespaceForm(form({ defaultPool: 'main.x' })).defaultPool !== undefined).toBe(true);
});

test('the webhook scope patterns are the generated ones', () => {
	expect(SCOPE_SLUG_PATTERN).toBe(rules.name.pattern);
	expect(SCOPE_NAMESPACE_PATTERN).toBe(rules.namespace.pattern);
	expect(SCOPE_NAMESPACE_PATTERN).not.toContain('\\-');
});

test('every rule pattern compiles under the v flag and agrees with the rule', () => {
	const slug = [SCOPE_SLUG_PATTERN, rules.name] as const;
	const ns = [SCOPE_NAMESPACE_PATTERN, rules.namespace] as const;
	expect(slug[0]).toBe(slug[1].pattern);
	expect(ns[0]).toBe(ns[1].pattern);
	for (const v of vectors) {
		const rule = (rules as unknown as Record<string, rules.NameRule>)[v.rule];
		const re = new RegExp('^(?:' + rule.pattern + ')$', 'v');
		for (const s of [...v.accept, ...v.refuse, 'a', 'team_a', 'team_a.prod', 'a.json', 'a-b', '', '.a', 'A']) {
			expect([v.rule, s.slice(0, 40), re.test(s)]).toEqual([v.rule, s.slice(0, 40), rule.regex.test(s)]);
		}
	}
});

test('login paths and name queries follow the generated rules', () => {
	expect(loginHref('/v1/auth/login/people-sso', '/x')).toContain('/v1/auth/login/people-sso');
	expect(loginHref('/v1/auth/login/People', '/x')).toBe('');
	expect(nameQuery('Deploy_x')).toBe('deploy_x');
	expect(nameQuery('a.b')).toBeNull();
});
