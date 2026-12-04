import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { dirname, join } from "node:path";
import test, { after } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import { build } from "esbuild";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const outDir = mkdtempSync(join(root, "tests", ".tmp-node-shutdown-"));
after(() => rmSync(outDir, { recursive: true, force: true }));

await build({
	entryPoints: { queue: join(root, "server/runtime/queue.ts"), shutdown: join(root, "server/runtime/shutdown.ts") },
	outdir: outDir,
	outExtension: { ".js": ".mjs" },
	bundle: true,
	platform: "node",
	format: "esm",
	target: "node22",
	tsconfig: join(root, "tsconfig.json"),
	packages: "external",
	logLevel: "silent",
});
const { InProcessQueue } = await import(pathToFileURL(join(outDir, "queue.mjs")).href);
const { createShutdownHandler, resolveShutdownTimeoutMs } = await import(pathToFileURL(join(outDir, "shutdown.mjs")).href);

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const quiet = { log() {}, warn() {}, error() {} };

test("drain waits for running and due jobs and reports delayed ones", async () => {
	const queue = new InProcessQueue("t");
	const done = [];
	queue.setConsumer(async (body) => { await sleep(60); done.push(body); });
	await queue.send(1);
	await queue.send(2);
	const result = await queue.drain(2000);
	assert.deepEqual(done.sort(), [1, 2]);
	assert.equal(result.drained, true);
	await queue.send(3, { delaySeconds: 30 });
	const delayed = await queue.drain(500);
	assert.equal(delayed.drained, true);
	assert.equal(delayed.waiting, 1);
	queue.stop();
});

test("drain gives up at the timeout", async () => {
	const queue = new InProcessQueue("t");
	queue.setConsumer(() => sleep(1000));
	await queue.send(1);
	const result = await queue.drain(100);
	assert.equal(result.drained, false);
	assert.equal(result.running, 1);
	queue.stop();
});

test("the timeout variable accepts 0 to 300 whole seconds and falls back to 8", () => {
	assert.equal(resolveShutdownTimeoutMs(undefined), 8000);
	assert.equal(resolveShutdownTimeoutMs("20"), 20000);
	assert.equal(resolveShutdownTimeoutMs("0"), 0);
	for (const bad of ["", "abc", "-1", "301", "1.5"]) assert.equal(resolveShutdownTimeoutMs(bad), 8000);
});

test("shutdown stops listeners, waits for a request and the queued job, then exits 0 once", async () => {
	const inbound = new InProcessQueue("in");
	const out = new InProcessQueue("out");
	const agent = new InProcessQueue("ag");
	const done = [];
	inbound.setConsumer(async (body) => { await sleep(80); done.push(body); });
	let requestListener;
	let closed = false;
	let stopped = 0;
	const server = { on: (_e, l) => { requestListener = l; }, close: () => { closed = true; } };
	const exits = [];
	const handler = createShutdownHandler({ server, runtime: { inboundQueue: inbound, outboundQueue: out, agentQueue: agent }, stopScheduler: () => { stopped += 1; }, stopAccepting: [() => { stopped += 10; }], timeoutMs: 3000, exit: (c) => exits.push(c), log: quiet });
	// a request still being served queues its job 100 ms later
	let closeResponse;
	requestListener({}, { once: (_e, cb) => { closeResponse = cb; } });
	setTimeout(async () => { await inbound.send("late"); closeResponse(); }, 100);
	await inbound.send("early");
	handler("SIGTERM");
	await sleep(600);
	assert.equal(closed, true);
	assert.equal(stopped, 11);
	assert.deepEqual(done.sort(), ["early", "late"]);
	assert.deepEqual(exits, [0]);
});

test("a second signal exits at once with 1", async () => {
	const queue = new InProcessQueue("q");
	queue.setConsumer(() => sleep(1000));
	await queue.send(1);
	const exits = [];
	const handler = createShutdownHandler({ server: { close() {} }, runtime: { inboundQueue: queue, outboundQueue: new InProcessQueue("o"), agentQueue: new InProcessQueue("a") }, stopScheduler() {}, timeoutMs: 5000, exit: (c) => exits.push(c), log: quiet });
	handler("SIGTERM");
	handler("SIGINT");
	assert.deepEqual(exits, [1]);
	queue.stop();
});
