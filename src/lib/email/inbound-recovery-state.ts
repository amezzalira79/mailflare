/**
 * Bookkeeping for raw inbound mail that was accepted but never parsed (self-hosted runtime only). A small
 * JSON object per raw key in the bucket records how many times a restart tried to parse it. It lives in the
 * bucket, not the database, so it needs no migration. The orphan sweeper reads it to leave mail alone until
 * a recovery pass has looked at it.
 */
export const RECOVERY_STATE_PREFIX = "inbound-recovery/";
/** Starts that may try (and fail) to parse one raw file before it is given up on and moved to quarantine. */
export const RECOVERY_MAX_ATTEMPTS = 3;

export type RecoveryState = { attempts: number; firstAttemptAt: number; lastAttemptAt: number; lastError?: string };

export function recoveryStateKey(rawKey: string): string {
	return `${RECOVERY_STATE_PREFIX}${rawKey.replace(/^inbound\//, "")}.json`;
}

export async function readRecoveryState(bucket: R2Bucket, rawKey: string): Promise<RecoveryState | null> {
	const object = await bucket.get(recoveryStateKey(rawKey));
	if (!object) return null;
	try {
		const value = JSON.parse(await object.text()) as Partial<RecoveryState>;
		if (typeof value.attempts !== "number") return null;
		return { attempts: value.attempts, firstAttemptAt: Number(value.firstAttemptAt) || 0, lastAttemptAt: Number(value.lastAttemptAt) || 0, lastError: value.lastError };
	} catch {
		return null;
	}
}

export async function writeRecoveryState(bucket: R2Bucket, rawKey: string, state: RecoveryState): Promise<void> {
	await bucket.put(recoveryStateKey(rawKey), JSON.stringify(state), { httpMetadata: { contentType: "application/json" } });
}

export async function clearRecoveryState(bucket: R2Bucket, rawKey: string): Promise<void> {
	await bucket.delete(recoveryStateKey(rawKey));
}
