/**
 * The clients of the services this page reads, and the read of all of them.
 *
 * # Why not payday's store
 *
 * payday's pages read through its store, so that a row drawn in six places
 * redraws in all of them when it changes -- a watch on the entity tells it.
 * What this page reads is not a stored row: a Condition, a Component's health
 * and a rule's criteria are what Ward's evaluation loop knows **now**, served
 * by services with no Watch (state.proto). So the page asks for all of it
 * again every few seconds (`poll.ts`), and reads through the clients.
 *
 * @module
 */

import { createClient, type Client, type Transport } from '@connectrpc/connect'

import {
	ComponentService,
	ConditionService,
	NodeService,
	RuleService,
	StatusService,
	type Component,
	type Condition,
	type Node,
	type Rule,
	type Status,
} from '../gen/ward/state_pb.js'

export interface Ward {
	readonly component: Client<typeof ComponentService>
	readonly condition: Client<typeof ConditionService>
	readonly rule: Client<typeof RuleService>
	readonly node: Client<typeof NodeService>
	readonly status: Client<typeof StatusService>
}

export function ward(transport: Transport): Ward {
	return {
		component: createClient(ComponentService, transport),
		condition: createClient(ConditionService, transport),
		rule: createClient(RuleService, transport),
		node: createClient(NodeService, transport),
		status: createClient(StatusService, transport),
	}
}

/** What the page draws, as one read of Ward. */
export interface Snapshot {
	readonly components: readonly Component[]
	readonly conditions: readonly Condition[]
	readonly rules: ReadonlyMap<string, Rule>
	readonly nodes: readonly Node[]
	readonly status: Status
	readonly at: Date
}

/** read reads everything the page draws, every page of every list. */
export async function read(w: Ward, signal: AbortSignal): Promise<Snapshot> {
	const opts = { signal }
	const [components, conditions, rules, nodes, status] = await Promise.all([
		all((after) => w.component.list({ after, size: PAGE }, opts)),
		all((after) => w.condition.list({ after, size: PAGE }, opts)),
		all((after) => w.rule.list({ after, size: PAGE }, opts)),
		all((after) => w.node.list({ after, size: PAGE }, opts)),
		w.status.get({}, opts),
	])
	return {
		components,
		conditions,
		rules: new Map(rules.map((r) => [r.id, r])),
		nodes,
		status,
		at: new Date(),
	}
}

const PAGE = 500

/** all follows a list's `next` to its end. */
async function all<T>(list: (after: string) => Promise<{ items: T[]; next: string }>): Promise<T[]> {
	const out: T[] = []
	let after = ''
	for (;;) {
		const res = await list(after)
		out.push(...res.items)
		if (res.next === '' || res.items.length === 0) {
			return out
		}
		after = res.next
	}
}
