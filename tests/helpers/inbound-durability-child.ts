import { createServer } from "node:http";
import { intakeIncomingMail } from "@/lib/email/intake";
import { processInboundMessage } from "@/lib/email/inbound";
import { readHeaderMap } from "@/lib/email/provider-trace";
import { bootRuntime } from "../../server/runtime/boot";
import { createNodeRuntime } from "../../server/runtime/env";
import { createShutdownHandler } from "../../server/runtime/shutdown";
import { isInboundQueueMessage } from "../../worker-utils";

/**
 * A stand-in for server/index.ts used by tests/inbound-durability.test.mjs: the same runtime, boot and
 * shutdown wiring, with the signed /api/inbound route reduced to the intake it calls, and without Next.
 *
 *   TEST_HOLD_QUEUE=1       queued jobs never start (the process dies "before parsing")
 *   TEST_SLOW_CONSUMER_MS   every inbound job waits this long before it runs
 */
const runtime = createNodeRuntime();
globalThis.__mailflareNodeEnv = runtime.env;
const { recovery } = await bootRuntime(runtime);

if (process.env.TEST_HOLD_QUEUE === "1") {
	runtime.inboundQueue.setConsumer(() => new Promise(() => {}));
} else if (process.env.TEST_SLOW_CONSUMER_MS) {
	const delay = Number(process.env.TEST_SLOW_CONSUMER_MS);
	runtime.inboundQueue.setConsumer(async (body) => {
		await new Promise((resolve) => setTimeout(resolve, delay));
		if (isInboundQueueMessage(body)) await processInboundMessage(runtime.env, body);
	});
}

const server = createServer((request, response) => {
	const chunks: Buffer[] = [];
	request.on("data", (chunk: Buffer) => chunks.push(chunk));
	request.on("end", () => {
		const { from, to, rawBase64 } = JSON.parse(Buffer.concat(chunks).toString("utf8")) as { from: string; to: string; rawBase64: string };
		const raw = Buffer.from(rawBase64, "base64");
		const buffer = raw.buffer.slice(raw.byteOffset, raw.byteOffset + raw.byteLength) as ArrayBuffer;
		intakeIncomingMail(runtime.env, { from, to, raw: buffer, headers: readHeaderMap(buffer) }, { forward: async () => true }).then(
			(result) => {
				response.writeHead(200, { "content-type": "application/json", connection: "close" });
				response.end(JSON.stringify(result));
			},
			(error) => {
				response.writeHead(500);
				response.end(String(error));
			},
		);
	});
});

const shutdown = createShutdownHandler({ server, runtime, stopScheduler: () => {} });
process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));

server.listen(0, "127.0.0.1", () => {
	const address = server.address();
	console.log(`READY port=${typeof address === "object" && address ? address.port : 0}`);
});
void Promise.resolve(recovery).then(
	(summary) => console.log(`RECOVERY_DONE ${JSON.stringify(summary ?? null)}`),
	(error) => console.log(`RECOVERY_FAILED ${String(error)}`),
);
