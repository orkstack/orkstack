import { expect, test } from 'bun:test';
import { commandId } from '../src/lib/palette/commands';

// Names are snake_case, so a_b and a__b must stay two palette ids.
test('commandId keeps underscores, so a_b and a__b are two ids', () => {
	expect(commandId('ns', 'a_b')).not.toBe(commandId('ns', 'a__b'));
	expect(commandId('ns', 'a_b')).toBe('ns-a_b');
});
