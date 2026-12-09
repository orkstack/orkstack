import { expect, test } from 'bun:test';
import { payloadEncryptionState } from '../src/lib/payloadEncryptionState';

// The Admin overview says what `orkctl admin info` says: whether payload
// encryption is in force and, when no namespace may select a key, the
// engine's reason, which begins with a PAYLOAD_ENCRYPTION_* reason.
test('in force with a key allowed reads as on, with no reason', () => {
	expect(payloadEncryptionState({ payloadEncryptionEnabled: true, payloadEncryptionUnavailable: '' })).toEqual({ label: 'on', reason: '' });
});

test('in force with no key allowed reads as on, and says no namespace may select one', () => {
	const why = 'PAYLOAD_ENCRYPTION_NO_KEY_ALLOWED: payload_encryption.allowed_keys allows no key';
	expect(payloadEncryptionState({ payloadEncryptionEnabled: true, payloadEncryptionUnavailable: why })).toEqual({
		label: 'on, no key allowed',
		reason: why
	});
});

test('a missing prerequisite reads as unavailable, with the reason', () => {
	const why = 'PAYLOAD_ENCRYPTION_NO_BUILD_ID: ORK_BUILD_ID is not set';
	expect(payloadEncryptionState({ payloadEncryptionEnabled: false, payloadEncryptionUnavailable: why })).toEqual({
		label: 'unavailable',
		reason: why
	});
});

test('an engine that reports neither reads as off', () => {
	expect(payloadEncryptionState({ payloadEncryptionEnabled: false, payloadEncryptionUnavailable: '' })).toEqual({ label: 'off', reason: '' });
});
