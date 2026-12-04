import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { dirname, join } from "node:path";
import test, { after } from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";
import { build } from "esbuild";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const directory = mkdtempSync(join(root, "node_modules", "mailflare-inactive-domain-test-"));
after(() => rmSync(directory, { recursive: true, force: true }));

// The domain lookup is the real helper; the database is a stub that answers with the status under test.
let domainRow = { status: "pending" };
globalThis.__domainRow = () => domainRow;
const mocks = {
	"next/server": "export const NextResponse={json:(data,init)=>Response.json(data,init)};",
	"@/lib/cloudflare": "export function getEnv(){return {INBOUND_WEBHOOK_SECRET:'secret',BUCKET:{head:async()=>null,put:async()=>{},delete:async()=>{}}}}",
	"@/lib/email/intake": "export async function intakeIncomingMail(env,input){globalThis.__intaked=(globalThis.__intaked||0)+1;return {action:'store'}}",
	"@/db": "export function getDb(){return {select:()=>({from:()=>({where:()=>({limit:async()=>{const row=globalThis.__domainRow();return row?[row]:[]}})})})}}",
};
await build({
	stdin: {
		contents: `
			export * as route from "./src/app/api/inbound/route.ts";
			export { signInbound } from "./src/lib/email/intake-signature.ts";
		`,
		resolveDir: root,
		sourcefile: "inactive-domain-entry.ts",
	},
	outfile: join(directory, "entry.mjs"),
	bundle: true,
	platform: "node",
	format: "esm",
	target: "node24",
	packages: "external",
	alias: { "@": join(root, "src") },
	plugins: [{
		name: "mocks",
		setup(builder) {
			builder.onResolve({ filter: /^(next\/server|@\/lib\/cloudflare|@\/lib\/email\/intake|@\/db)$/ }, (args) => ({ path: args.path, namespace: "mock" }));
			builder.onLoad({ filter: /.*/, namespace: "mock" }, (args) => ({ contents: mocks[args.path], loader: "js" }));
		},
	}],
	logLevel: "silent",
});
const m = await import(pathToFileURL(join(directory, "entry.mjs")).href);

async function post(to) {
	const body = new TextEncoder().encode(`From: a@ext.test\r\nTo: ${to}\r\nSubject: hi\r\n\r\nbody\r\n`).buffer;
	const headers = { "x-mailflare-from": "a@ext.test", "x-mailflare-to": to, "x-mailflare-signature": await m.signInbound("secret", body, "a@ext.test", to) };
	return m.route.POST(new Request("https://mail.test/api/inbound", { method: "POST", headers, body }));
}

test("/api/inbound refuses mail for a pending domain with a retryable 503 and stores nothing", async () => {
	globalThis.__intaked = 0;
	domainRow = { status: "pending" };
	const response = await post("me@two.test");
	assert.equal(response.status, 503);
	assert.equal(response.headers.get("retry-after"), "300");
	assert.match((await response.json()).error, /not active yet/);
	assert.equal(globalThis.__intaked, 0);
});

test("/api/inbound still accepts mail for an active domain", async () => {
	globalThis.__intaked = 0;
	domainRow = { status: "active" };
	const response = await post("me@one.test");
	assert.equal(response.status, 200);
	assert.equal(globalThis.__intaked, 1);
});

test("/api/inbound leaves unknown domains to the intake as before", async () => {
	globalThis.__intaked = 0;
	domainRow = null;
	const response = await post("me@nowhere.test");
	assert.equal(response.status, 200);
	assert.equal(globalThis.__intaked, 1);
});
