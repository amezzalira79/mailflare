import type { InProcessQueue } from "./queue";
import type { NodeRuntime } from "./types";

/** Docker waits 10 s after SIGTERM before it kills the container; raise both together (stop_grace_period) to wait longer. */
export const DEFAULT_SHUTDOWN_TIMEOUT_SECONDS = 8;
const MAX_SHUTDOWN_TIMEOUT_SECONDS = 300;

/** SHUTDOWN_TIMEOUT_SECONDS: whole seconds, 0 to 300. Anything else falls back to the default. */
export function resolveShutdownTimeoutMs(value: string | undefined): number {
	const seconds = value?.trim() ? Number(value) : NaN;
	return (Number.isInteger(seconds) && seconds >= 0 && seconds <= MAX_SHUTDOWN_TIMEOUT_SECONDS ? seconds : DEFAULT_SHUTDOWN_TIMEOUT_SECONDS) * 1000;
}

type HttpServerLike = {
	close(callback?: () => void): unknown;
	on?(event: "request", listener: (request: unknown, response: { once(event: "close", listener: () => void): unknown }) => void): unknown;
	closeIdleConnections?: () => void;
};

type ShutdownOptions = {
	server: HttpServerLike;
	runtime: Pick<NodeRuntime, "inboundQueue" | "outboundQueue" | "agentQueue">;
	stopScheduler: () => void;
	/** Other listeners (the SMTP server) that must stop taking new work first. */
	stopAccepting?: Array<() => void>;
	timeoutMs?: number;
	exit?: (code: number) => void;
	log?: Pick<Console, "log" | "warn" | "error">;
};

/**
 * The handler for SIGTERM and SIGINT on the self-hosted server. It stops taking new connections, waits
 * for requests that are already being served (a relay POST that has not queued its job yet), then for the
 * queue jobs that are running or due, and only then exits, all within SHUTDOWN_TIMEOUT_SECONDS. Jobs that
 * wait for a retry or a scheduled time are dropped, as before; inbound mail is on disk and is recovered
 * on the next start. A second signal exits at once.
 */
export function createShutdownHandler({
	server,
	runtime,
	stopScheduler,
	stopAccepting = [],
	timeoutMs = resolveShutdownTimeoutMs(process.env.SHUTDOWN_TIMEOUT_SECONDS),
	exit = (code) => process.exit(code),
	log = console,
}: ShutdownOptions): (signal?: string) => void {
	let activeRequests = 0;
	server.on?.("request", (_request, response) => {
		activeRequests += 1;
		response.once("close", () => { activeRequests -= 1; });
	});
	let stopping = false;

	async function run(signal: string) {
		const deadline = Date.now() + timeoutMs;
		const remaining = () => Math.max(0, deadline - Date.now());
		log.log(`[shutdown] ${signal} received: not accepting new requests, waiting up to ${Math.round(timeoutMs / 1000)} s for running work`);
		stopScheduler();
		for (const stop of stopAccepting) {
			try { stop(); } catch (error) { log.warn("[shutdown] could not stop a listener", error); }
		}
		// The callback is not awaited: open WebSockets keep a server from ever finishing its close.
		server.close();
		server.closeIdleConnections?.();
		while (activeRequests > 0 && remaining() > 0) await new Promise((resolve) => setTimeout(resolve, 25));
		if (activeRequests > 0) log.warn(`[shutdown] ${activeRequests} request(s) still running at the timeout`);

		const queues: Array<[string, InProcessQueue]> = [["inbound", runtime.inboundQueue], ["outbound", runtime.outboundQueue], ["agent", runtime.agentQueue]];
		const results = await Promise.all(queues.map(async ([name, queue]) => [name, await queue.drain(remaining())] as const));
		for (const [name, result] of results) {
			if (!result.drained) log.warn(`[shutdown] ${name} queue not drained at the timeout: ${result.running} running, ${result.due} due. Inbound mail is kept on disk and parsed again on the next start`);
			if (result.waiting) log.warn(`[shutdown] ${name} queue: ${result.waiting} delayed job(s) (retries, scheduled or undo-send mail) are dropped`);
		}
		for (const [, queue] of queues) queue.stop();
		log.log(`[shutdown] done after ${Math.round(timeoutMs - remaining())} ms`);
		exit(0);
	}

	return (signal = "SIGTERM") => {
		if (stopping) {
			log.warn(`[shutdown] ${signal} received again: exiting now`);
			exit(1);
			return;
		}
		stopping = true;
		// Nothing above should reject, but a failure here must not leave the process hanging.
		run(signal).catch((error) => {
			log.error("[shutdown] failed", error);
			exit(1);
		});
		setTimeout(() => exit(0), timeoutMs + 2000).unref();
	};
}
