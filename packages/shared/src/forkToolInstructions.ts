import { PRISM_DELEGATE_ROLES } from "@t3tools/contracts/prism";

/** Prism guidance shared by every provider runtime. */
export const T3_CODE_TOOL_USE_INSTRUCTIONS = `<t3_code_tool_use>
Use the t3-code MCP tools for visible agent work. Delegate children with delegate_task (role, or an explicit prismRole kit, and optional lane); launch explicitly requested top-level work with t3_thread_launch. Prism chooses provider, model and effort unless the user supplies an explicit target/modelSelection. Never substitute shell agent CLIs. Prism delegate roles: ${PRISM_DELEGATE_ROLES.join(", ")}.
Use task_status/task_cancel for delegated tasks and t3_thread_read/t3_thread_wait/t3_thread_interrupt for ordinary threads. Each review round is a new delegate_task call with its full brief and prior findings. To continue the same job after a stop or a cleared blocker, t3_thread_send to its childThreadId; the finished follow-up wakes you like the first result. Use t3_pending_request_respond only within its advertised permissions.
Machine recovery is automatic: usage limits wait for reset; retryable provider failures receive at most one persisted retry on the same provider and model. Stop and retirement cancel recovery. Completed or silent work stays the parent's decision.
After a user message, end with one short visible line on what is running or what happens next, including when you delegated work. Always pass on a child's blocker, failure, result or question. Reply exactly [[no-reply]] (never empty text or leaked reasoning) only on a wake when nobody is waiting for an answer and there is no result, blocker or question for the user.
</t3_code_tool_use>`;
