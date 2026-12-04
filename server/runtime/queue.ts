/**
 * The Queue producer API with an in-process consumer. Delivery order and the
 * retry policy match wrangler.jsonc (three retries, ten seconds apart on
 * failure). Jobs live in memory and are not persisted: a shutdown waits for the
 * ones that are running or due with `drain`, and what a crash or a timeout
 * leaves behind is only the raw inbound file already on disk.
 */
export type QueueConsumer = (body: unknown) => Promise<void>;

type Pending = { body: unknown; attempts: number };

/** Queue bodies can carry a credential (an IMAP import's password), which never goes to the log. */
function redactSecrets(body: unknown): unknown {
	return body && typeof body === "object" && "imapPassword" in body ? { ...body, imapPassword: "[redacted]" } : body;
}

export class InProcessQueue {
	private consumer: QueueConsumer | null = null;
	private readonly maxRetries: number;
	/** Pending timers; the value says whether the job is due right away (no delay) or waits for a retry or a scheduled time. */
	private readonly timers = new Map<ReturnType<typeof setTimeout>, boolean>();
	private inFlight = 0;

	constructor(readonly name: string, options?: { maxRetries?: number }) {
		this.maxRetries = options?.maxRetries ?? 3;
	}

	setConsumer(consumer: QueueConsumer) {
		this.consumer = consumer;
	}

	async send(body: unknown, options?: { delaySeconds?: number }) {
		this.schedule({ body, attempts: 0 }, (options?.delaySeconds ?? 0) * 1000);
	}

	async sendBatch(messages: Iterable<{ body: unknown; delaySeconds?: number }>) {
		for (const message of messages) await this.send(message.body, { delaySeconds: message.delaySeconds });
	}

	async metrics() {
		return { backlogCount: this.timers.size };
	}

	private schedule(pending: Pending, delayMs: number) {
		const timer = setTimeout(() => {
			this.timers.delete(timer);
			void this.deliver(pending);
		}, delayMs);
		this.timers.set(timer, delayMs === 0);
	}

	private async deliver(pending: Pending) {
		if (!this.consumer) {
			this.schedule(pending, 1000);
			return;
		}
		this.inFlight += 1;
		try {
			await this.consumer(pending.body);
		} catch (error) {
			console.error(`Queue ${this.name}: job failed`, error);
			if (pending.attempts < this.maxRetries) this.schedule({ body: pending.body, attempts: pending.attempts + 1 }, 10_000);
			else console.error(`Queue ${this.name}: giving up after ${this.maxRetries} retries`, redactSecrets(pending.body));
		} finally {
			this.inFlight -= 1;
		}
	}

	/**
	 * Waits until no job is running and none is due right away, or until `timeoutMs` passes. Jobs that wait
	 * for a retry or a scheduled time (undo-send, webhook backoff) are not waited for; `stop` drops them.
	 */
	async drain(timeoutMs: number): Promise<{ drained: boolean; running: number; due: number; waiting: number }> {
		const deadline = Date.now() + Math.max(0, timeoutMs);
		const state = () => {
			const due = [...this.timers.values()].filter(Boolean).length;
			return { running: this.inFlight, due, waiting: this.timers.size - due };
		};
		while ((this.inFlight > 0 || state().due > 0) && Date.now() < deadline) {
			await new Promise((resolve) => setTimeout(resolve, Math.min(25, Math.max(1, deadline - Date.now()))));
		}
		const { running, due, waiting } = state();
		return { drained: running === 0 && due === 0, running, due, waiting };
	}

	stop() {
		for (const timer of this.timers.keys()) clearTimeout(timer);
		this.timers.clear();
	}
}

export function openQueue<T>(name: string): Queue<T> & InProcessQueue {
	return new InProcessQueue(name) as unknown as Queue<T> & InProcessQueue;
}
