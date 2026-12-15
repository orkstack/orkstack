// Namespace → Identity's reading and editing of a namespace's identity
// policy (docs/TASK_IDENTITY.md, "A namespace's identity policy"): the
// audiences its tasks may ask for and the grants they may act as. The policy
// is written with its own etag, in an UpdateNamespace that changes nothing
// else; the server checks every rule, and these only catch, before a
// request, what it would surely refuse.
import { create } from '@bufbuild/protobuf';
import { grantName, matches } from './names.gen';
import { GrantSchema, NamespaceIdentitySchema, type Grant, type NamespaceIdentity, type PayloadEncryption } from '#lib/gen/orkstack/v1/namespace_pb.ts';
import { cliLine } from '#lib/runDetail.ts';

/** The kinds of start a grant may serve (Grant.origins); empty serves every kind. */
export const GRANT_ORIGINS = ['submit', 'schedule', 'trigger', 'event-source', 'parent-run', 'run-again'] as const;

export interface GrantEdit {
	name: string;
	provider: string;
	principal: string;
	/** One Orkflow a line: a name, `*`, or `<owner>/<name>`. */
	orkflows: string;
	origins: string[];
	currentOnly: boolean;
}

export interface PolicyEdit {
	/** One audience a line. */
	audiences: string;
	grants: GrantEdit[];
	identitiesCurrentOnly: boolean;
	/** Empty takes the deployment's identity.attempts.extra. */
	attemptsExtra: string;
}

const lines = (text: string) =>
	text
		.split('\n')
		.map((l) => l.trim())
		.filter((l) => l !== '');

/** policyEdit is the form for a stored policy. */
export function policyEdit(p: NamespaceIdentity | undefined): PolicyEdit {
	return {
		audiences: (p?.audiences ?? []).join('\n'),
		grants: Object.entries(p?.grants ?? {})
			.sort(([a], [b]) => a.localeCompare(b))
			.map(([name, g]) => ({ name, provider: g.provider, principal: g.principal, orkflows: g.orkflows.join('\n'), origins: [...g.origins], currentOnly: g.currentOnly })),
		identitiesCurrentOnly: p?.identitiesCurrentOnly ?? false,
		attemptsExtra: p?.attemptsExtra === undefined ? '' : String(p.attemptsExtra)
	};
}

/**
 * policyFrom is the policy an edit says, with its etag. The server reads the
 * whole policy, an absent key as a cleared one, so the key the namespace holds
 * (kept) rides along unchanged: only the payload key panel selects or clears it.
 */
export function policyFrom(e: PolicyEdit, etag: string, kept?: PayloadEncryption): NamespaceIdentity {
	const grants: Record<string, Grant> = {};
	for (const g of e.grants) {
		grants[g.name.trim()] = create(GrantSchema, {
			provider: g.provider.trim(),
			principal: g.principal.trim(),
			orkflows: lines(g.orkflows),
			origins: GRANT_ORIGINS.filter((o) => g.origins.includes(o)),
			currentOnly: g.currentOnly
		});
	}
	const extra = e.attemptsExtra.trim();
	return create(NamespaceIdentitySchema, {
		audiences: lines(e.audiences),
		grants,
		identitiesCurrentOnly: e.identitiesCurrentOnly,
		etag,
		attemptsExtra: extra === '' ? undefined : Number(extra),
		payloadEncryption: kept
	});
}

// A grant's name: pkg/names at 63 bytes (provider.ValidGrantName).
const GRANT_NAME = grantName.regex;

/** policyProblems names each field the server would refuse; max is the deployment's bound on the allowance, where the answer gave one. */
export function policyProblems(e: PolicyEdit, max?: number): string[] {
	const out: string[] = [];
	const seen = new Set<string>();
	for (const g of e.grants) {
		const name = g.name.trim();
		if (!matches(grantName, name)) out.push(`Grant name “${name}”: lowercase letters, digits and _, starting with a letter, at most 63 characters.`);
		if (seen.has(name)) out.push(`Two grants are named “${name}”.`);
		seen.add(name);
		if (!g.provider.trim() || !g.principal.trim()) out.push(`Grant “${name}” needs a provider and a principal.`);
	}
	const extra = e.attemptsExtra.trim();
	if (extra !== '' && !/^\d{1,9}$/.test(extra)) out.push('Extra attempts is a whole number, 0 or more, or empty for the deployment’s default.');
	else if (extra !== '' && max !== undefined && Number(extra) > max) out.push(`Extra attempts is at most ${max}, the deployment’s bound.`);
	return out;
}

/** grantWords says, in words, whom a grant serves. */
export function grantWords(g: Grant): { orkflows: string; origins: string; versions: string } {
	return {
		orkflows: g.orkflows.length === 0 ? 'no Orkflow yet' : g.orkflows.includes('*') && g.orkflows.length === 1 ? 'every Orkflow of this namespace' : g.orkflows.join(', '),
		origins: g.origins.length === 0 ? 'every kind of start' : g.origins.join(', '),
		versions: g.currentOnly ? 'the current version only' : 'any version'
	};
}

/** policyCommand is the `orkctl namespace update` line that sets what the form holds. */
export function policyCommand(namespace: string, e: PolicyEdit): string {
	const words = ['--clear-audiences'];
	for (const a of lines(e.audiences)) words.push('--audience', a);
	for (const g of e.grants) {
		const name = g.name.trim();
		words.push('--grant', `${name}=${g.provider.trim()}:${g.principal.trim()}`);
		for (const o of lines(g.orkflows)) words.push('--grant-orkflow', `${name}=${o}`);
		for (const o of g.origins) words.push('--grant-origin', `${name}=${o}`);
		if (g.currentOnly) words.push('--grant-current-only', name);
	}
	if (e.identitiesCurrentOnly) words.push('--identities-current-only');
	const extra = e.attemptsExtra.trim();
	words.push(...(extra === '' ? ['--clear-attempts-extra'] : ['--attempts-extra', extra]));
	return cliLine(['orkctl', 'namespace', 'update'], [namespace], words);
}

/**
 * historyEnd is the note under a namespace's policy history when the list is
 * done and does not reach revision 1: a revision a lifecycle rule removed, or
 * a policy written before revisions were linked. Never "not found".
 */
export function historyEnd(revisions: { revision: bigint }[], nextPageToken: string): string {
	if (nextPageToken || revisions.length === 0) return '';
	const oldest = revisions[revisions.length - 1].revision;
	return oldest > 1n ? `History ends here: revisions before ${oldest} are not on record.` : '';
}

/** policyCleared says a revision held no policy: no audience, no grant, no allowance and no version rule. */
export function policyCleared(p: NamespaceIdentity | undefined): boolean {
	if (!p) return true;
	return p.audiences.length === 0 && Object.keys(p.grants).length === 0 && p.attemptsExtra === undefined && !p.identitiesCurrentOnly;
}
