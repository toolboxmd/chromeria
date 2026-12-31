import type { ThreadId } from "@t3tools/contracts/baseSchemas";

/** Fork: replaces the side chat framing in a consultation (toolboxmd/chromeria#1601). */
export const consultationFraming = (openerThreadId: ThreadId) =>
  `You are in a side chat beside the main thread, opened by the agent in T3 thread ${JSON.stringify(openerThreadId)} to consult you. The main thread may still be running in the same worktree. Answer that agent from what the main thread knows; it reads your replies here. Edit no files, and do not continue or redo the main thread's task.`;
