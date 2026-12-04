import { inArray } from "drizzle-orm";
import { getDb } from "@/db";
import { messages } from "@/db/schema";
import { processInboundMessage, type InboundQueueMessage } from "@/lib/email/inbound";
import {
	RECOVERY_MAX_ATTEMPTS,
	clearRecoveryState,
	readRecoveryState,
	writeRecoveryState,
} from "@/lib/email/inbound-recovery-state";

const PREFIX = "inbound/";
const PAGE = 100;
const LOOKUP_BATCH = 50;
export const RECOVERY_CONCURRENCY = 4;

export type RecoverySummary = { scanned: number; alreadyStored: number; recovered: number; failed: number; quarantined: number };

type Log = Pick<Console, "log" | "warn" | "error">;

/**
 * Run on every start of the self-hosted server. Mail the relay or SMTP listener accepted is already in the
 * bucket under `inbound/`, but the in-memory queue that would have parsed it dies with the process. Every
 * raw file that no stored message refers to is parsed again, with a bounded number of parses at a time.
 *
 * It is idempotent: processInboundMessage skips a raw key a message already points to, and a recovered file
 * is not looked at again because it is stored or deleted. A file that fails is retried on the next starts,
 * and moved to `inbound-failed/` (with a .json beside it) after RECOVERY_MAX_ATTEMPTS failed attempts, each of which is logged with its key. Nothing is deleted. A file that
 * cannot be read, or has no envelope recipient, takes the same path and never stops the others or the boot.
 */
export async function recoverInboundMail(env: CloudflareEnv, options: { concurrency?: number; log?: Log } = {}): Promise<RecoverySummary> {
	const log = options.log ?? console;
	const summary: RecoverySummary = { scanned: 0, alreadyStored: 0, recovered: 0, failed: 0, quarantined: 0 };
	const db = getDb(env);
	const keys: string[] = [];
	let cursor: string | undefined;
	do {
		const listing = await env.BUCKET.list({ prefix: PREFIX, cursor, limit: PAGE });
		keys.push(...listing.objects.map((object) => object.key));
		cursor = listing.truncated ? listing.cursor : undefined;
	} while (cursor);

	const orphans: string[] = [];
	for (let index = 0; index < keys.length; index += LOOKUP_BATCH) {
		const batch = keys.slice(index, index + LOOKUP_BATCH);
		const stored = new Set((await db.select({ key: messages.rawR2Key }).from(messages).where(inArray(messages.rawR2Key, batch))).map((row) => row.key));
		summary.scanned += batch.length;
		summary.alreadyStored += stored.size;
		orphans.push(...batch.filter((key) => !stored.has(key)));
	}
	if (!orphans.length) {
		log.log(`[inbound-recovery] ${summary.scanned} raw file(s) found, nothing to recover`);
		return summary;
	}
	log.log(`[inbound-recovery] ${orphans.length} raw file(s) without a stored message, parsing them again`);

	const queue = [...orphans];
	const workers = Array.from({ length: Math.max(1, Math.min(options.concurrency ?? RECOVERY_CONCURRENCY, queue.length)) }, async () => {
		for (let key = queue.shift(); key; key = queue.shift()) {
			const outcome = await recoverOne(env, key, log);
			summary[outcome] += 1;
		}
	});
	await Promise.all(workers);
	log.log(`[inbound-recovery] done: ${summary.recovered} recovered, ${summary.failed} failed (will retry), ${summary.quarantined} moved to quarantine`);
	return summary;
}

const QUARANTINE_PREFIX = "inbound-failed/";
const quarantineKey = (key: string) => `${QUARANTINE_PREFIX}${key.replace(/^inbound\//, "")}`;

/** Copies the raw file and a description next to it, and only then removes the original. */
async function quarantine(bucket: R2Bucket, key: string, info: { attempts: number; lastError: string; at: string }): Promise<void> {
	const source = await bucket.get(key);
	const target = quarantineKey(key);
	if (source) await bucket.put(target, await source.arrayBuffer(), { httpMetadata: { contentType: "message/rfc822" }, customMetadata: source.customMetadata });
	await bucket.put(`${target}.json`, JSON.stringify({ key, attempts: info.attempts, lastError: info.lastError, failedAt: info.at }, null, 2), { httpMetadata: { contentType: "application/json" } });
	if (source) await bucket.delete(key);
}

async function recoverOne(env: CloudflareEnv, key: string, log: Log): Promise<"recovered" | "failed" | "quarantined"> {
	const bucket = env.BUCKET;
	const previous = await readRecoveryState(bucket, key).catch(() => null);
	const attempts = (previous?.attempts ?? 0) + 1;
	const now = Date.now();
	// Recorded before the attempt: a file that kills the process while it is parsed still counts.
	await writeRecoveryState(bucket, key, { attempts, firstAttemptAt: previous?.firstAttemptAt ?? now, lastAttemptAt: now, lastError: previous?.lastError }).catch(() => undefined);
	try {
		const head = await bucket.head(key);
		const from = head?.customMetadata?.from;
		const to = head?.customMetadata?.to;
		if (!head) {
			await clearRecoveryState(bucket, key);
			return "recovered";
		}
		if (!head.size) throw new Error("the file is empty");
		if (!from || !to) throw new Error("the envelope sender or recipient is missing from the file's metadata");
		const message: InboundQueueMessage = { from, to, rawR2Key: key };
		await processInboundMessage(env, message);
		// A finished run either stored the message or dropped the mail on purpose (and deleted the file).
		if (await bucket.head(key)) {
			const [stored] = await getDb(env).select({ key: messages.rawR2Key }).from(messages).where(inArray(messages.rawR2Key, [key])).limit(1);
			if (!stored) await bucket.delete(key);
		}
		await clearRecoveryState(bucket, key);
		log.log(`[inbound-recovery] ${key}: parsed again`);
		return "recovered";
	} catch (error) {
		const reason = error instanceof Error ? error.message : String(error);
		await writeRecoveryState(bucket, key, { attempts, firstAttemptAt: previous?.firstAttemptAt ?? now, lastAttemptAt: Date.now(), lastError: reason.slice(0, 300) }).catch(() => undefined);
		if (attempts >= RECOVERY_MAX_ATTEMPTS) {
			try {
				await quarantine(bucket, key, { attempts, lastError: reason.slice(0, 300), at: new Date().toISOString() });
				await clearRecoveryState(bucket, key).catch(() => undefined);
				log.error(`[inbound-recovery] ${key}: giving up after ${attempts} failed attempts, moved to ${quarantineKey(key)} (${reason})`);
				return "quarantined";
			} catch (moveError) {
				// Never delete what could not be copied: it stays in inbound/ and the next start tries again.
				log.error(`[inbound-recovery] ${key}: could not move it to quarantine, kept in place (${moveError instanceof Error ? moveError.message : String(moveError)})`);
				return "failed";
			}
		}
		log.warn(`[inbound-recovery] ${key}: attempt ${attempts} of ${RECOVERY_MAX_ATTEMPTS} failed, kept for the next start (${reason})`);
		return "failed";
	}
}
