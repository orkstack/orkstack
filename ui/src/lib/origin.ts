import type { OrkflowRef } from './gen/orkstack/v1/orkflow_pb';
import { RunOriginKind, RunOriginKindSchema, type RunOrigin } from './gen/orkstack/v1/run_pb';

// The user-facing spelling of an origin kind in a rendered row: the proto
// value's name after RUN_ORIGIN_KIND_, lowercased, "_" as "-" — "submit",
// "trigger", "schedule", "parent-run", "run-again", "event-source". It is the one rule
// pkg/artifacts.OriginKindSlug and cmd/orkctl's originKindSlug apply too, so
// the CLI's ORIGIN column, the archive key and this page all spell a kind the
// same way. A filter names a kind by its enum short name (origin.kind=TRIGGER,
// docs/UI_CLI_PARITY.md "Filtering lists"), which also accepts this spelling.
const ORIGIN_KIND_PREFIX = 'RUN_ORIGIN_KIND_';

/** originKindSlug spells kind; UNSPECIFIED (and an undeclared number) is ''. */
export function originKindSlug(kind: RunOriginKind): string {
	if (kind === RunOriginKind.UNSPECIFIED) return '';
	const value = RunOriginKindSchema.values.find((candidate) => candidate.number === kind);
	if (!value) return '';
	return value.name.slice(ORIGIN_KIND_PREFIX.length).toLowerCase().replaceAll('_', '-');
}

/** UNRECORDED is what a run recorded before origins existed renders as. */
export const UNRECORDED = 'unrecorded';

/**
 * originLabel renders an origin in one short phrase — "trigger trg-…",
 * "submit", "run-again ork-…" — or "unrecorded" for a run with none. Never
 * "submit" for a missing origin: nothing supports that claim.
 */
export function originLabel(origin?: RunOrigin): string {
	const slug = origin ? originKindSlug(origin.kind) : '';
	if (!slug) return UNRECORDED;
	return origin?.id ? `${slug} ${origin.id}` : slug;
}

/**
 * originReferenceURL returns an origin's reference as a URL only when a caller
 * of the API supplied it and it provably is an http(s) one. Anything else is
 * shown as text and never interpreted: an event source's reference is text a
 * publisher chose.
 */
export function originReferenceURL(origin: RunOrigin | undefined): string | null {
	if (!origin?.reference) return null;
	switch (origin.kind) {
		case RunOriginKind.SUBMIT:
		case RunOriginKind.TRIGGER:
		case RunOriginKind.RUN_AGAIN:
			break;
		default:
			return null;
	}
	try {
		const url = new URL(origin.reference);
		return url.protocol === 'http:' || url.protocol === 'https:' ? url.href : null;
	} catch {
		return null;
	}
}

/**
 * originLink is where the origin's id leads on this UI, or null when it leads
 * nowhere: a trigger opens the orkflow's Triggers tab and a schedule its
 * Schedules tab — where the row the description names lives — and a source or
 * parent run opens that run. The namespace is applied by the caller.
 */
export function originLinkPath(origin: RunOrigin | undefined, orkflowName: string): string | null {
	if (!origin || !origin.id) return null;
	switch (origin.kind) {
		case RunOriginKind.TRIGGER:
			return orkflowName ? `/orkflows/${encodeURIComponent(orkflowName)}?tab=triggers` : null;
		case RunOriginKind.SCHEDULE:
			return orkflowName ? `/orkflows/${encodeURIComponent(orkflowName)}?tab=schedules` : null;
		case RunOriginKind.RUN_AGAIN:
		case RunOriginKind.PARENT_RUN:
			return `/runs/${encodeURIComponent(origin.id)}`;
		case RunOriginKind.EVENT_SOURCE:
			// By its name, which the description keeps, and the id that started
			// the run: a source made since under that name is told apart there.
			return origin.description
				? `/admin/event-sources/${encodeURIComponent(origin.description)}?${new URLSearchParams({ id: origin.id })}`
				: null;
		default:
			return null;
	}
}

/**
 * originRootRunPath is where the root run of a composed chain leads, or null
 * when there is nothing to add to the origin's own link: no root recorded (a
 * top-level run, or a child recorded before the root was), or a root that is
 * the parent the origin already links. The namespace is applied by the caller.
 */
export function originRootRunPath(origin: RunOrigin | undefined): string | null {
	if (!origin?.rootRunId || origin.rootRunId === origin.id) return null;
	return `/runs/${encodeURIComponent(origin.rootRunId)}`;
}

/** An Orkflow an origin names: name@version, or namespace/name@version for another namespace's. */
function originOrkflow(ref: OrkflowRef | undefined): string {
	if (!ref?.name) return '';
	const label = `${ref.name}@${ref.version}`;
	return ref.namespace ? `${ref.namespace}/${label}` : label;
}

/** The composed task that started a child run, and the Orkflow it is of; null for any other run. */
export function originParentTask(origin: RunOrigin | undefined): { task: string; orkflow: string } | null {
	if (!origin?.parentTaskId) return null;
	return { task: origin.parentTaskId, orkflow: originOrkflow(origin.parentOrkflow) };
}

/**
 * The root of a child run's chain: its Orkflow when the root is not the parent
 * (whose Orkflow the parent task already names), and what started it.
 */
export function originRoot(origin: RunOrigin | undefined): { orkflow: string; startedBy: string } {
	const root = origin?.rootOrigin;
	return {
		orkflow: origin && origin.rootRunId !== origin.id ? originOrkflow(origin.rootOrkflow) : '',
		startedBy: root && originKindSlug(root.kind) ? originLabel(root) : ''
	};
}

/**
 * originEventSource is what a run an event source started is said by: the
 * source's name and the message's identity, which a publisher chose and which
 * is text. Null for any other run.
 */
export function originEventSource(origin: RunOrigin | undefined): { name: string; message: string } | null {
	if (origin?.kind !== RunOriginKind.EVENT_SOURCE) return null;
	return { name: origin.description || origin.id, message: origin.reference };
}

/** The caption on an unrecorded origin. */
export const UNRECORDED_CAPTION = 'This run started before origins were recorded.';
