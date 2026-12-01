/**
 * What the page draws, from one read of Ward.
 *
 * - **Parts**, to choose from at the top. A Ward usually watches one thing:
 *   one Component everything else is under, whose children are then the
 *   parts. With several such roots, the roots are.
 * - **Sections**, one for each Component that holds Conditions of its own, in
 *   the tree's order and named by its path below the part chosen.
 * - **Groups and tiles.** A tile is one Condition. Ward knows nothing bigger
 *   -- a motor is its state rule's Condition and its temperature rule's -- so
 *   the tiles of one rule sit together under the rule's id, each named by
 *   what tells it apart: its key, or its node. A rule with one Condition and
 *   no key is a tile of its own, named by the rule.
 * - **Troubles**: every Condition whose verdict is not normal, once each, for
 *   the sheet at the bottom.
 *
 * @module
 */

import type { Component, Condition, Rule } from '../gen/ward/state_pb.js'
import type { Snapshot } from './client.js'
import { describe } from './criteria.js'
import { health, rank, verdict, type Tone, type Verdict } from './verdict.js'

/** A Condition's identity: (rule, node, key). */
export function id(c: { readonly rule: string; readonly node: string; readonly key: string }): string {
	return `${c.rule}\u0000${c.node}\u0000${c.key}`
}

/** Names in the order a person counts them: head_2 before head_10. */
export function natural(a: string, b: string): number {
	return a.localeCompare(b, undefined, { numeric: true })
}

export interface Tile {
	readonly id: string
	readonly condition: Condition
	/** What tells it apart from the others of its group: its key, its node, or its rule. */
	readonly name: string
	readonly verdict: Verdict
}

export interface Group {
	/** The rule whose Conditions these are; '' for the tiles that are a rule each. */
	readonly rule: string
	/** The rule's normal condition in a line, e.g. "≤ 65"; '' when there is none to say. */
	readonly normal: string
	readonly tiles: readonly Tile[]
}

export interface Section {
	/** Unique among the sections: the Component's name, or '' for what no Component holds. */
	readonly key: string
	/** Undefined for the Conditions no Component holds. */
	readonly component: Component | undefined
	/** Where it is below the part chosen, e.g. ["모터", "머리"]. */
	readonly path: readonly string[]
	readonly groups: readonly Group[]
}

export interface Part {
	/** A Component's name; '' is every part. */
	readonly name: string
	readonly health: Verdict
	/** How many Conditions under it are not normal. */
	readonly troubled: number
}

export interface Trouble {
	readonly tile: Tile
	/** The paths of the Components that hold it, e.g. [["센서"]]; none when no Component does. */
	readonly where: readonly (readonly string[])[]
}

export interface Found {
	readonly condition: Condition
	readonly where: readonly (readonly string[])[]
	/** The part it is under; '' when it is under none. */
	readonly part: string
}

export interface Model {
	/** The one Component everything is under, when there is one. */
	readonly system: Component | undefined
	/** Every part (''), then the parts to choose from. */
	readonly parts: readonly Part[]
	/** The sections under the part ('' for every part). A part there is no such Component for is every part. */
	sections(part: string): readonly Section[]
	/** The Condition (rule, node, key), and where it is. */
	find(rule: string, node: string, key: string): Found | undefined
	/** What is not normal, what needs looking at first first. */
	readonly troubles: readonly Trouble[]
}

/** The Conditions no Component holds are a section of their own, under every part. */
export const OUTSIDE = '구성요소 밖'

export function model(s: Snapshot): Model {
	const byName = new Map(s.components.map((c) => [c.name, c]))
	const kids = new Map<string, Component[]>()
	for (const c of s.components) {
		const parent = c.parent !== c.name && byName.has(c.parent) ? c.parent : ''
		kids.set(parent, [...(kids.get(parent) ?? []), c])
	}
	for (const list of kids.values()) {
		list.sort((a, b) => natural(a.name, b.name))
	}
	const children = (name: string): readonly Component[] => kids.get(name) ?? []

	const roots = children('')
	const system = roots.length === 1 ? roots[0] : undefined
	const top = system !== undefined ? children(system.name) : roots

	// A Component carries its Conditions as of its own read; the list of all
	// of them is the one to show, and the same Condition in two Components is
	// one Condition.
	const all = new Map(s.conditions.map((c) => [id(c), c]))
	const current = (c: Condition): Condition => all.get(id(c)) ?? c
	const holders = new Map<string, Component[]>()
	for (const c of s.components) {
		for (const x of c.conditions) {
			holders.set(id(x), [...(holders.get(id(x)) ?? []), c])
		}
	}

	const pathOf = (c: Component): string[] => {
		const out: string[] = []
		const seen = new Set<string>()
		for (let x: Component | undefined = c; x !== undefined && x !== system && !seen.has(x.name); x = byName.get(x.parent)) {
			seen.add(x.name)
			out.unshift(x.name)
		}
		return out
	}

	const section = (c: Component, path: readonly string[]): Section => ({
		key: c.name,
		component: c,
		path: path.length > 0 ? path : [c.name],
		groups: groups(c.conditions.map(current), s.rules),
	})
	const walk = (c: Component, path: readonly string[], out: Section[], seen: Set<string>): void => {
		if (seen.has(c.name)) {
			return
		}
		seen.add(c.name)
		if (c.conditions.length > 0) {
			out.push(section(c, path))
		}
		for (const k of children(c.name)) {
			walk(k, [...path, k.name], out, seen)
		}
	}
	const outside = s.conditions.filter((c) => !holders.has(id(c)))

	const sections = (part: string): Section[] => {
		const out: Section[] = []
		const seen = new Set<string>()
		const chosen = part !== '' ? byName.get(part) : undefined
		if (chosen !== undefined && chosen !== system) {
			walk(chosen, [], out, seen)
			return out
		}
		if (system !== undefined) {
			seen.add(system.name)
			if (system.conditions.length > 0) {
				out.push(section(system, [system.name]))
			}
		}
		for (const c of top) {
			walk(c, [c.name], out, seen)
		}
		if (outside.length > 0) {
			out.push({ key: '', component: undefined, path: [OUTSIDE], groups: groups(outside, s.rules) })
		}
		return out
	}

	const troubles: Trouble[] = s.conditions
		.map((c) => ({ c, v: verdict(c) }))
		.filter(({ v }) => v.tone !== 'ok')
		.sort((a, b) => rank(a.c) - rank(b.c) || natural(a.c.rule, b.c.rule) || natural(a.c.key, b.c.key) || natural(a.c.node, b.c.node))
		.map(({ c, v }) => ({
			tile: { id: id(c), condition: c, name: c.key || c.node || c.rule, verdict: v },
			where: (holders.get(id(c)) ?? []).map(pathOf),
		}))

	const troubledUnder = (c: Component): number => {
		const ids = new Set<string>()
		const seen = new Set<string>()
		const visit = (x: Component): void => {
			if (seen.has(x.name)) {
				return
			}
			seen.add(x.name)
			for (const k of x.conditions) {
				const now = current(k)
				if (verdict(now).tone !== 'ok') {
					ids.add(id(now))
				}
			}
			children(x.name).forEach(visit)
		}
		visit(c)
		return ids.size
	}

	const parts: Part[] = [
		{
			name: '',
			health: system !== undefined ? health(system.health) : worst(roots.map((r) => health(r.health))),
			troubled: troubles.length,
		},
		...top.map((c) => ({ name: c.name, health: health(c.health), troubled: troubledUnder(c) })),
	]

	return {
		system,
		parts,
		sections,
		find(rule, node, key) {
			const k = id({ rule, node, key })
			const c = all.get(k) ?? holders.get(k)?.[0]?.conditions.find((x) => id(x) === k)
			if (c === undefined) {
				return undefined
			}
			const where = (holders.get(k) ?? []).map(pathOf)
			return { condition: c, where, part: where[0]?.[0] ?? '' }
		},
		troubles,
	}
}

/**
 * groups puts the Conditions of one section into tiles, a group to a rule,
 * each tile named by what tells it apart within its group.
 */
export function groups(cs: readonly Condition[], rules: ReadonlyMap<string, Rule>): Group[] {
	const by = new Map<string, Condition[]>()
	for (const c of cs) {
		by.set(c.rule, [...(by.get(c.rule) ?? []), c])
	}
	const singles: Tile[] = []
	const out: Group[] = []
	for (const rule of [...by.keys()].sort(natural)) {
		const list = by.get(rule) ?? []
		const [only] = list
		if (list.length === 1 && only !== undefined && only.key === '') {
			singles.push(tile(only, rule))
			continue
		}
		const nodes = new Set(list.map((c) => c.node)).size > 1
		const r = rules.get(rule)
		out.push({
			rule,
			normal: r !== undefined ? describe(r).normal : '',
			tiles: list.map((c) => tile(c, name(c, nodes))).sort((a, b) => natural(a.name, b.name)),
		})
	}
	return singles.length > 0 ? [{ rule: '', normal: '', tiles: singles }, ...out] : out
}

function name(c: Condition, nodes: boolean): string {
	if (c.key === '') {
		return c.node !== '' ? c.node : c.rule
	}
	return nodes && c.node !== '' ? `${c.key} · ${c.node}` : c.key
}

function tile(c: Condition, name: string): Tile {
	return { id: id(c), condition: c, name, verdict: verdict(c) }
}

const WORST: readonly Tone[] = ['bad', 'warn', 'info', 'unknown', 'nodata', 'cleared', 'ok']

/** worst is the verdict that needs looking at first; normal when there is none. */
export function worst(vs: readonly Verdict[]): Verdict {
	let out: Verdict = { label: '정상', tone: 'ok', why: '' }
	for (const v of vs) {
		if (WORST.indexOf(v.tone) < WORST.indexOf(out.tone)) {
			out = v
		}
	}
	return out
}

/**
 * The tiles by what they read as, in the order they need looking at: e.g.
 * [["비정상", 3], ["정상", 40]]. A section's header says it.
 */
export function tally(tiles: readonly Tile[]): [string, number][] {
	const order = [...tiles].sort((a, b) => rank(a.condition) - rank(b.condition))
	const out = new Map<string, number>()
	for (const t of order) {
		out.set(t.verdict.label, (out.get(t.verdict.label) ?? 0) + 1)
	}
	return [...out]
}

/** split sets a name's last part apart from what qualifies it: "robot." and "motor_state", "tof/" and "tof_0". */
export function split(name: string): [string, string] {
	const at = Math.max(name.lastIndexOf('.'), name.lastIndexOf('/'))
	return at > 0 && at < name.length - 1 ? [name.slice(0, at + 1), name.slice(at + 1)] : ['', name]
}
