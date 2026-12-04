import { join, resolve } from "node:path";
import { processAgentDraftJob } from "@/lib/agent/jobs/utils";
import { processInboundMessage } from "@/lib/email/inbound";
import { processOutboundQueue, type OutboundQueueMessage } from "@/lib/email/send";
import { processWebhookRetry, type WebhookRetryMessage } from "@/lib/email/webhooks";
import { processImportJob } from "@/lib/import/jobs";
import { applyPendingMigrations } from "@/lib/migrations/service";
import { isImportJobMessage, isInboundQueueMessage, isWebhookRetryMessage } from "../../worker-utils";
import { recoverInboundMail } from "./inbound-recovery";
import { applyMigrations } from "./migrate";
import type { NodeRuntime } from "./types";

/**
 * What the self-hosted server does before it takes traffic: bring the schema up to date and
 * attach the job consumers to the in-process queues. Kept apart from server/index.ts (which
 * also starts Next) so the same wiring can be started without it.
 */
export async function bootRuntime(runtime: NodeRuntime): Promise<{ migrated: string[]; recovery: Promise<unknown> }> {
	const { env } = runtime;
	const migrated = runtime.database
		? await applyMigrations(runtime.database, resolve(process.env.MIGRATIONS_DIR ?? join(process.cwd(), "drizzle", "migrations")))
		: (await applyPendingMigrations(env.DB)).applied;
	if (migrated.length) console.log(`Applied ${migrated.length} migration(s): ${migrated.join(", ")}`);

	runtime.inboundQueue.setConsumer(async (body) => {
		if (isInboundQueueMessage(body)) await processInboundMessage(env, body);
	});
	runtime.outboundQueue.setConsumer(async (body) => {
		if (isWebhookRetryMessage(body)) await processWebhookRetry(env, body as WebhookRetryMessage);
		else if (isImportJobMessage(body)) await processImportJob(env, body);
		else await processOutboundQueue(env, body as OutboundQueueMessage);
	});
	runtime.agentQueue.setConsumer(async (body) => {
		if (typeof body === "object" && body !== null && (body as { kind?: unknown }).kind === "agent.draft" && typeof (body as { jobId?: unknown }).jobId === "string") await processAgentDraftJob(env, (body as { jobId: string }).jobId);
	});

	// Not awaited: a slow or broken file must never hold the server back from listening.
	const recovery = recoverInboundMail(env).catch((error) => {
		console.error("[inbound-recovery] aborted", error);
		return null;
	});
	return { migrated, recovery };
}
