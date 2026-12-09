// payloadEncryptionState is what the Admin overview shows of an engine's
// payload encryption, as `orkctl admin info` does: whether it is in force
// and, when no namespace may select a key, the engine's reason, which begins
// with a PAYLOAD_ENCRYPTION_* reason (docs/REASONS.md). An engine that
// reports neither, one from before the reason, reads as off.
export function payloadEncryptionState(info: {
	payloadEncryptionEnabled: boolean;
	payloadEncryptionUnavailable: string;
}): { label: string; reason: string } {
	const reason = info.payloadEncryptionUnavailable;
	if (info.payloadEncryptionEnabled) {
		return { label: reason ? 'on, no key allowed' : 'on', reason };
	}
	return { label: reason ? 'unavailable' : 'off', reason };
}
