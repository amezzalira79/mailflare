import { eq } from "drizzle-orm";
import type { AppDatabase } from "@/db";
import { domains } from "@/db/schema";
import { parseRecipientAddress } from "@/lib/email/recipient-address";

/**
 * Mail for a domain that exists but is not `active` (added with DNS skipped, or whose setup never finished) has
 * no routing: `resolveInboundAddress` only sees active domains, so the intake would store the message, the queue
 * would find no route and delete it, after the sender was already told it was accepted. Receivers ask first and
 * refuse with a temporary failure, so the sender keeps the message and retries once the domain is activated.
 * Unknown domains are not covered here; they are refused (or ignored) by the callers as before.
 */
export async function findInactiveRecipientDomain(db: AppDatabase, toAddress: string): Promise<string | null> {
	const parsed = parseRecipientAddress(toAddress);
	if (!parsed) return null;
	const [domain] = await db.select({ status: domains.status }).from(domains).where(eq(domains.hostname, parsed.domain)).limit(1);
	return domain && domain.status !== "active" ? parsed.domain : null;
}

export const INACTIVE_DOMAIN_MESSAGE = "The recipient's domain is not active yet, try again later";
