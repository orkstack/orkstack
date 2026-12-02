import { expect, test } from 'bun:test';
import { create } from '@bufbuild/protobuf';
import { timestampFromDate } from '@bufbuild/protobuf/wkt';
import { localWallClock, runContextFact, scheduleFireFacts } from '../src/lib/scheduleFire';
import {
	DataIntervalAbsence,
	DataIntervalSchema,
	RunContextStateSchema,
	RunContextStatus,
	RunOriginKind,
	RunOriginSchema,
	RunScheduleFireSchema,
	RunSchema,
	ScheduleFireKind
} from '../src/lib/gen/orkstack/v1/run_pb';

const at = (iso: string) => timestampFromDate(new Date(iso));
const scheduled = (fire: Parameters<typeof create<typeof RunScheduleFireSchema>>[1]) =>
	create(RunSchema, {
		origin: create(RunOriginSchema, { kind: RunOriginKind.SCHEDULE, id: 'sch-1', schedule: create(RunScheduleFireSchema, fire) })
	});

test('the wall clock keeps seconds only when they are not zero', () => {
	expect(localWallClock('2026-11-02T00:00:00-05:00')).toBe('2026-11-02 00:00');
	expect(localWallClock('2026-11-10T10:17:23Z')).toBe('2026-11-10 10:17:23');
	expect(localWallClock('not a time')).toBe('not a time');
});

test('a fire on schedule across the fall-back night says its local interval', () => {
	const facts = scheduleFireFacts(
		scheduled({
			nominalTime: at('2026-11-02T05:00:00Z'),
			nominalTimeLocal: '2026-11-02T00:00:00-05:00',
			firedAt: at('2026-11-02T05:00:03Z'),
			timeZone: 'America/New_York',
			kind: ScheduleFireKind.SCHEDULED,
			dataInterval: create(DataIntervalSchema, {
				start: at('2026-11-01T04:00:00Z'),
				end: at('2026-11-02T05:00:00Z'),
				startLocal: '2026-11-01T00:00:00-04:00',
				endLocal: '2026-11-02T00:00:00-05:00'
			})
		})
	);
	expect(facts?.fire.text).toBe('On schedule, due 2026-11-02 00:00 (America/New_York)');
	expect(facts?.fire.tip).toContain('due 2026-11-02T00:00:00-05:00 (America/New_York), fired 2026-11-02T05:00:03Z');
	expect(facts?.interval.text).toBe('2026-11-01 00:00 to 2026-11-02 00:00');
	expect(facts?.interval.tip).toBe('From 2026-11-01T00:00:00-04:00 to 2026-11-02T00:00:00-05:00 (America/New_York), the end excluded.');
});

test('a fire with no interval says why', () => {
	for (const [absent, words] of [
		[DataIntervalAbsence.JITTERED, 'a data interval needs jitter: 0'],
		[DataIntervalAbsence.FIRST_FIRE_TIME, 'precedes this one'],
		[DataIntervalAbsence.SEARCH_EXHAUSTED, 'No earlier fire time']
	] as const) {
		const facts = scheduleFireFacts(
			scheduled({ nominalTime: at('2026-11-10T10:17:23Z'), kind: ScheduleFireKind.BY_HAND, dataIntervalAbsent: absent })
		);
		expect(facts?.fire.text).toBe('By hand, due 2026-11-10 10:17:23 (UTC)');
		expect(facts?.fire.tip).toContain('(UTC)');
		expect(facts?.interval.text).toBe('None');
		expect(facts?.interval.tip).toContain(words);
	}
});

test('only a run a fire started has fire facts', () => {
	expect(scheduleFireFacts(undefined)).toBeNull();
	expect(scheduleFireFacts(create(RunSchema, { origin: create(RunOriginSchema, { kind: RunOriginKind.SCHEDULE, id: 'sch-1' }) }))).toBeNull();
	expect(scheduleFireFacts(create(RunSchema, { origin: create(RunOriginSchema, { kind: RunOriginKind.SUBMIT }) }))).toBeNull();
});

test('the run context is a fact only when the tasks were given none', () => {
	const given = create(RunSchema, { runContext: create(RunContextStateSchema, { status: RunContextStatus.AVAILABLE }) });
	expect(runContextFact(given)).toBeNull();
	expect(runContextFact(undefined)).toBeNull();
	expect(runContextFact(create(RunSchema, {}))?.tip).toBe('No run context is recorded for this run, so its tasks may be told nothing of it.');
});
