import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { request } from "node:http";
import { dirname, join } from "node:path";
import test, { after } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import Database from "better-sqlite3";
import { build } from "esbuild";

/**
 * End-to-end checks of what happens to mail the self-hosted server has accepted (the relay got its 200)
 * but not yet parsed. They run the real runtime wiring (SQLite, file bucket, in-process queues, boot and
 * shutdown handlers) in child processes through tests/helpers/inbound-durability-child.ts, which is
 * server/index.ts without Next, and kill or stop those processes the way a restart does.
 */
const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const outDir = mkdtempSync(join(root, "tests", ".tmp-inbound-durability-"));
after(() => rmSync(outDir, { recursive: true, force: true }));

await build({
	entryPoints: {
		child: join(root, "tests/helpers/inbound-durability-child.ts"),
		bucket: join(root, "server/runtime/file-bucket.ts"),
		database: join(root, "server/runtime/sqlite-database.ts"),
		migrate: join(root, "server/runtime/migrate.ts"),
		sweeper: join(root, "src/lib/email/raw-sweeper.ts"),
		runtimeEnv: join(root, "server/runtime/env.ts"),
	},
	outdir: outDir,
	outExtension: { ".js": ".mjs" },
	bundle: true,
	platform: "node",
	format: "esm",
	target: "node22",
	tsconfig: join(root, "tsconfig.json"),
	packages: "external",
	alias: { "cloudflare:workers": join(root, "server/runtime/cloudflare-workers.ts") },
	define: { "process.env.MAILFLARE_RUNTIME": '"node"' },
	logLevel: "silent",
});

const load = (name) => import(pathToFileURL(join(outDir, `${name}.mjs`)).href);
const { FileBucket } = await load("bucket");
const { SqliteDatabase } = await load("database");
const { applyMigrations } = await load("migrate");
const { sweepOrphanedRawMail } = await load("sweeper");
const { createNodeRuntime } = await load("runtimeEnv");

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function waitFor(check, label, timeoutMs = 10_000) {
	const deadline = Date.now() + timeoutMs;
	for (;;) {
		const value = await check();
		if (value) return value;
		if (Date.now() > deadline) assert.fail(`timed out waiting for ${label}`);
		await sleep(50);
	}
}

async function createFixture(t) {
	const dataDir = mkdtempSync(join(outDir, "data-"));
	mkdirSync(join(dataDir, "blobs"), { recursive: true });
	const database = new SqliteDatabase(join(dataDir, "mailflare.sqlite"));
	await applyMigrations(database, join(root, "drizzle/migrations"));
	const now = Math.floor(Date.now() / 1000);
	database.db.prepare("INSERT INTO users (id, email, name, password_hash, created_at) VALUES ('u1', 'kevin@example.com', 'Kevin', 'x', ?)").run(now);
	database.db.prepare("INSERT INTO domains (id, user_id, hostname, zone_id, status, created_at) VALUES ('d1', 'u1', 'example.com', 'zone', 'active', ?)").run(now);
	database.db.prepare("INSERT INTO mailboxes (id, user_id, domain_id, local_part, created_at) VALUES ('mb1', 'u1', 'd1', 'kevin', ?)").run(now);
	database.db.close();

	const children = [];
	t.after(() => {
		for (const child of children) child.proc.kill("SIGKILL");
	});

	async function startChild(extraEnv = {}) {
		const proc = spawn(process.execPath, [join(outDir, "child.mjs")], {
			cwd: root,
			env: {
				PATH: process.env.PATH,
				HOME: outDir,
				NODE_ENV: "production",
				MAILFLARE_RUNTIME: "node",
				DATA_DIR: dataDir,
				MIGRATIONS_DIR: join(root, "drizzle/migrations"),
				SPAM_DOMAIN_AGE_CHECK: "off",
				SMTP_INBOUND_PORT: "0",
				...extraEnv,
			},
		});
		const child = { proc, output: "", port: 0, exited: new Promise((resolve) => proc.once("exit", (code, signal) => resolve({ code, signal }))) };
		for (const stream of [proc.stdout, proc.stderr]) stream.on("data", (chunk) => { child.output += chunk; });
		children.push(child);
		await waitFor(() => {
			const match = /READY port=(\d+)/.exec(child.output);
			if (match) child.port = Number(match[1]);
			return match;
		}, "the child to listen", 30_000);
		return child;
	}

	/** The relay's POST, reduced to what the intake needs. Resolves with the status once the response is complete. */
	function accept(child, raw, to = "kevin@example.com") {
		return new Promise((resolve, reject) => {
			const body = JSON.stringify({ from: "sender@elsewhere.example", to, rawBase64: raw.toString("base64") });
			const req = request({ host: "127.0.0.1", port: child.port, method: "POST", agent: false, headers: { "content-type": "application/json", "content-length": Buffer.byteLength(body) } }, (res) => {
				res.resume();
				res.on("end", () => resolve(res.statusCode));
			});
			req.on("error", reject);
			req.end(body);
		});
	}

	const subjects = () => {
		const db = new Database(join(dataDir, "mailflare.sqlite"), { readonly: true });
		try {
			return db.prepare("SELECT subject FROM messages ORDER BY subject").all().map((row) => row.subject);
		} finally {
			db.close();
		}
	};
	const rawFiles = () => {
		try {
			return readdirSync(join(dataDir, "blobs", "inbound")).filter((name) => name.endsWith(".eml")).sort();
		} catch {
			return [];
		}
	};
	const bucket = new FileBucket(join(dataDir, "blobs"));
	return { dataDir, startChild, accept, subjects, rawFiles, bucket };
}

const mail = (subject, to = "kevin@example.com") =>
	Buffer.from(`From: Sender <sender@elsewhere.example>\r\nTo: ${to}\r\nSubject: ${subject}\r\nMessage-ID: <${randomBytes(6).toString("hex")}@elsewhere.example>\r\nDate: Thu, 03 Dec 2026 12:00:00 +0000\r\n\r\nbody of ${subject}\r\n`);

async function stop(child, signal = "SIGKILL") {
	child.proc.kill(signal);
	return child.exited;
}

test("control: a message the live queue parses is stored (the harness itself works)", async (t) => {
	const { startChild, accept, subjects } = await createFixture(t);
	const child = await startChild();
	assert.equal(await accept(child, mail("control")), 200);
	await waitFor(() => subjects().length === 1, "the message to be stored");
	assert.deepEqual(subjects(), ["control"]);
});

test("mail accepted before a SIGKILL shows up in the webmail after the restart", async (t) => {
	const { startChild, accept, subjects, rawFiles } = await createFixture(t);
	const first = await startChild({ TEST_HOLD_QUEUE: "1" });
	for (const name of ["one", "two", "three"]) assert.equal(await accept(first, mail(`kill ${name}`)), 200);
	// The relay has its 200, the raw files are on disk and no job has started to parse them.
	assert.equal(rawFiles().length, 3);
	assert.deepEqual(subjects(), []);
	await stop(first, "SIGKILL");

	await startChild();
	await waitFor(() => subjects().length === 3, "the three accepted messages to be stored");
	assert.deepEqual(subjects(), ["kill one", "kill three", "kill two"]);
});

test("SIGTERM waits for the jobs that are running and every accepted message is stored", async (t) => {
	const { startChild, accept, subjects } = await createFixture(t);
	const child = await startChild({ TEST_SLOW_CONSUMER_MS: "700" });
	for (const name of ["a", "b", "c", "d"]) assert.equal(await accept(child, mail(`term ${name}`)), 200);
	assert.deepEqual(subjects(), []);
	child.proc.kill("SIGTERM");

	const { code } = await child.exited;
	assert.equal(code, 0);
	assert.deepEqual(subjects(), ["term a", "term b", "term c", "term d"], child.output);
});

test("restarting more than once never duplicates a recovered message", async (t) => {
	const { startChild, accept, subjects, rawFiles } = await createFixture(t);
	const first = await startChild({ TEST_HOLD_QUEUE: "1" });
	assert.equal(await accept(first, mail("again one")), 200);
	assert.equal(await accept(first, mail("again two")), 200);
	await stop(first);
	const filesBefore = rawFiles();

	const second = await startChild();
	await waitFor(() => subjects().length === 2, "the accepted messages to be stored");
	await stop(second);
	for (let restart = 0; restart < 2; restart += 1) {
		const next = await startChild();
		await waitFor(() => /RECOVERY_DONE/.test(next.output), "recovery to finish");
		await sleep(500);
		await stop(next);
	}
	assert.deepEqual(subjects(), ["again one", "again two"]);
	assert.deepEqual(rawFiles(), filesBefore);
});

test("corrupt or unusable leftovers are logged, never stop the boot and never block a valid one", async (t) => {
	const { dataDir, startChild, subjects, bucket } = await createFixture(t);
	const inbound = join(dataDir, "blobs", "inbound");
	mkdirSync(inbound, { recursive: true });
	// Garbage bytes with an unreadable sidecar.
	writeFileSync(join(inbound, "zz-garbage.eml"), randomBytes(2048));
	writeFileSync(join(inbound, "zz-garbage.eml.meta.json"), "{not json");
	// An empty file with no sidecar at all.
	writeFileSync(join(inbound, "zz-empty.eml"), "");
	// A message whose sidecar lost the envelope recipient.
	const orphan = mail("no recipient");
	await bucket.put("inbound/zz-no-recipient.eml", orphan, { customMetadata: { from: "sender@elsewhere.example" } });
	// A good one, as the intake would have stored it.
	const good = mail("valid leftover");
	await bucket.put(`inbound/${createHash("sha256").update(good).digest("hex")}.eml`, good, { customMetadata: { from: "sender@elsewhere.example", to: "kevin@example.com" } });

	// Each start is one attempt: the unusable files are retried, then moved to quarantine, never deleted.
	const outputs = [];
	for (let start = 1; start <= 3; start += 1) {
		const child = await startChild();
		await waitFor(() => /RECOVERY_DONE/.test(child.output), "recovery to finish");
		if (start === 1) await waitFor(() => subjects().includes("valid leftover"), "the valid leftover to be stored");
		outputs.push(child.output);
		await stop(child);
	}
	for (const name of ["zz-garbage.eml", "zz-empty.eml", "zz-no-recipient.eml"]) {
		for (const [index, output] of outputs.entries()) {
			assert.match(output, new RegExp(`\\[inbound-recovery\\][^\\n]*${name.replace(".", "\\.")}`), `a log line for ${name} on start ${index + 1}\n${output}`);
		}
		assert.match(outputs[2], new RegExp(`moved to inbound-failed/${name.replace(".", "\\.")}`));
		assert.ok(existsSync(join(dataDir, "blobs", "inbound-failed", name)) || name === "zz-empty.eml", `${name} is in quarantine`);
		assert.ok(existsSync(join(dataDir, "blobs", "inbound-failed", `${name}.json`)), `${name} has a description`);
		assert.equal(existsSync(join(inbound, name)), false, `${name} left inbound/`);
	}
	const info = JSON.parse(readFileSync(join(dataDir, "blobs", "inbound-failed", "zz-no-recipient.eml.json"), "utf8"));
	assert.equal(info.key, "inbound/zz-no-recipient.eml");
	assert.equal(info.attempts, 3);
	assert.match(info.lastError, /recipient/);
	assert.ok(Date.parse(info.failedAt) > 0);
	assert.deepEqual(subjects(), ["valid leftover"]);
});

test("the daily sweep leaves unparsed mail alone until a restart has tried it, then removes what stays unusable", async (t) => {
	const { dataDir, bucket } = await createFixture(t);
	const previous = process.env.DATA_DIR;
	process.env.DATA_DIR = dataDir;
	t.after(() => { process.env.DATA_DIR = previous; });
	const runtime = createNodeRuntime();
	const old = new Date(Date.now() - 3 * 24 * 3600 * 1000);
	const put = async (key) => {
		await bucket.put(key, mail(key), { customMetadata: { from: "a@b.example", to: "kevin@example.com" } });
		const sidecar = join(dataDir, "blobs", `${key}.meta.json`);
		writeFileSync(sidecar, JSON.stringify({ ...JSON.parse(readFileSync(sidecar, "utf8")), uploaded: old.toISOString() }));
	};
	await put("inbound/never-tried.eml");
	await put("inbound/tried.eml");
	await bucket.put("inbound-recovery/tried.eml.json", JSON.stringify({ attempts: 1, firstAttemptAt: 1, lastAttemptAt: 1 }));
	await put("inbound-failed/quarantined.eml");
	await bucket.put("inbound-failed/quarantined.eml.json", "{}");
	const removed = await sweepOrphanedRawMail(runtime.env);
	assert.equal(removed, 1);
	assert.ok(await bucket.head("inbound-failed/quarantined.eml"), "quarantine is never swept");
	assert.ok(await bucket.head("inbound-failed/quarantined.eml.json"));
	assert.ok(await bucket.head("inbound/never-tried.eml"), "mail no restart has looked at is kept");
	assert.equal(await bucket.head("inbound/tried.eml"), null);
	assert.equal(await bucket.head("inbound-recovery/tried.eml.json"), null);
});
