import type { NodeRuntime } from "./types";

type ShutdownOptions = {
	server: { close(callback?: () => void): unknown };
	runtime: Pick<NodeRuntime, "inboundQueue" | "outboundQueue" | "agentQueue">;
	stopScheduler: () => void;
	exit?: (code: number) => void;
};

/** The handler for SIGTERM and SIGINT on the self-hosted server. */
export function createShutdownHandler({ server, runtime, stopScheduler, exit = (code) => process.exit(code) }: ShutdownOptions): (signal?: string) => void {
	return () => {
		stopScheduler();
		runtime.inboundQueue.stop();
		runtime.outboundQueue.stop();
		runtime.agentQueue.stop();
		server.close(() => exit(0));
		setTimeout(() => exit(0), 5000).unref();
	};
}
