import { timestampDate, type Timestamp } from '@bufbuild/protobuf/wkt';
import {
	DataIntervalAbsence,
	RunContextStatus,
	RunOriginKind,
	ScheduleFireKind,
	type Run
} from './gen/orkstack/v1/run_pb';

// What a schedule fire told its run (docs/ORKFLOW_SCHEDULES.md, "What a fire
// tells its run"), and whether the run's tasks are given its run context, as
// the run header's facts say them. `orkctl run get` says the same in its Fire,
// Data interval and Run context lines (cmd/orkctl/run_context_lines.go).

/** One header fact: its visible text, and the full statement its tip and screen-reader text carry. */
export interface FireFact {
	text: string;
	tip: string;
}

export interface ScheduleFireFacts {
	fire: FireFact;
	interval: FireFact;
}

/**
 * The local rendering of an instant, "2026-11-02 00:00", from the RFC 3339
 * text the fire was prepared with in the schedule's zone; seconds are kept
 * only when they are not zero.
 */
export function localWallClock(rfc3339: string): string {
	const match = /^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2})(:\d{2})?/.exec(rfc3339);
	if (!match) return rfc3339;
	const seconds = match[3] && match[3] !== ':00' ? match[3] : '';
	return `${match[1]} ${match[2]}${seconds}`;
}

function utc(ts: Timestamp | undefined): string {
	return ts ? timestampDate(ts).toISOString().replace(/\.\d{3}Z$/, 'Z') : '';
}

const ABSENCE_WORDS: Record<DataIntervalAbsence, string> = {
	[DataIntervalAbsence.UNSPECIFIED]: 'This run has no data interval.',
	[DataIntervalAbsence.FIRST_FIRE_TIME]: 'No fire time of the schedule precedes this one.',
	[DataIntervalAbsence.SEARCH_EXHAUSTED]: 'No earlier fire time of the schedule was found.',
	[DataIntervalAbsence.JITTERED]: 'The schedule has jitter, so no interval has clean bounds; a data interval needs jitter: 0.'
};

/**
 * The header's Fire and Data interval facts for a run a schedule fire
 * started; null for any other run, and for one recorded before fires were.
 */
export function scheduleFireFacts(run: Pick<Run, 'origin'> | null | undefined): ScheduleFireFacts | null {
	const origin = run?.origin;
	const fire = origin?.schedule;
	if (!fire || origin.kind !== RunOriginKind.SCHEDULE) return null;
	const zone = fire.timeZone || 'UTC';
	const due = fire.nominalTimeLocal || utc(fire.nominalTime);
	const scheduled = fire.kind === ScheduleFireKind.SCHEDULED;
	const kind = scheduled ? 'On schedule' : fire.kind === ScheduleFireKind.BY_HAND ? 'By hand' : 'Fired';
	const fired = utc(fire.firedAt);
	const out: ScheduleFireFacts = {
		fire: {
			text: `${kind}, due ${localWallClock(due)} (${zone})`,
			tip: `${scheduled ? 'One of the schedule’s fire times explains this fire' : fire.kind === ScheduleFireKind.BY_HAND ? 'No fire time of the schedule explains this fire' : 'No kind is recorded for this fire'}; due ${due} (${zone})${fired ? `, fired ${fired}` : ''}.`
		},
		interval: { text: 'None', tip: ABSENCE_WORDS[fire.dataIntervalAbsent] ?? ABSENCE_WORDS[DataIntervalAbsence.UNSPECIFIED] }
	};
	const iv = fire.dataInterval;
	if (iv) {
		const start = iv.startLocal || utc(iv.start);
		const end = iv.endLocal || utc(iv.end);
		out.interval = {
			text: `${localWallClock(start)} to ${localWallClock(end)}`,
			tip: `From ${start} to ${end} (${zone}), the end excluded.`
		};
	}
	return out;
}

/** The header's run-context fact: shown only for a run that records none. */
export function runContextFact(run: Pick<Run, 'runContext'> | null | undefined): FireFact | null {
	if (!run || run.runContext?.status === RunContextStatus.AVAILABLE) return null;
	return { text: 'None recorded', tip: 'No run context is recorded for this run, so its tasks may be told nothing of it.' };
}
