import { create, type MessageInitShape } from '@bufbuild/protobuf'
import { describe as suite, expect, test } from 'vitest'

import { ComponentSchema, ConditionSchema, CriteriaSchema, RuleSchema, StatusSchema } from '../gen/ward/state_pb.js'
import type { Snapshot } from './client.js'
import { groups, model, split, tally } from './model.js'

const cond = (c: MessageInitShape<typeof ConditionSchema>) => create(ConditionSchema, { node: 'rt', state: 'inactive', ...c })
const comp = (name: string, parent: string, conditions: ReturnType<typeof cond>[] = [], h = 'healthy') =>
	create(ComponentSchema, { name, parent, health: h, conditions })

const motor = (key: string, state = 'inactive') => cond({ rule: 'robot.motor_state', key, state, severity: 'error' })
const temp = (key: string) => cond({ rule: 'robot.motor_temperature', key })
const nodeRule = (node: string, state = 'inactive') => cond({ rule: 'node.unobservable', node, state, severity: 'error' })
const sensor = (key: string, state = 'inactive') => cond({ rule: 'robot.sensor_state', key, state, severity: 'warning' })
const lost = cond({ rule: 'robot.diag_lost' })
const stalled = cond({ rule: 'robot.diag_stalled' })

function snapshot(components: ReturnType<typeof comp>[], extra: ReturnType<typeof cond>[] = []): Snapshot {
	const conditions = [...new Map([...components.flatMap((c) => c.conditions), ...extra].map((c) => [`${c.rule}/${c.node}/${c.key}`, c])).values()]
	return {
		components,
		conditions,
		rules: new Map([
			['robot.motor_temperature', create(RuleSchema, { id: 'robot.motor_temperature', kind: 'metric', criteria: create(CriteriaSchema, { metric: 't', normalMax: 65 }) })],
		]),
		nodes: [],
		status: create(StatusSchema, {}),
		at: new Date(0),
	}
}

// One system, its parts, and a part with parts of its own.
const robot = () =>
	snapshot([
		comp('robot', '', [], 'degraded'),
		comp('nodes', 'robot', [nodeRule('work'), nodeRule('rt')]),
		comp('motors', 'robot'),
		comp('head', 'motors', [motor('head_10'), motor('head_2'), temp('head_2'), temp('head_10')]),
		comp('arm', 'motors', [motor('arm_1', 'active')]),
		comp('sensors', 'robot', [sensor('tof/tof_0', 'active'), sensor('uss_1')], 'degraded'),
		comp('loop', 'robot', [lost, stalled]),
	])

suite('parts', () => {
	test('are the children of the one system, after every part', () => {
		const m = model(robot())
		expect(m.system?.name).toBe('robot')
		expect(m.parts.map((p) => p.name)).toEqual(['', 'loop', 'motors', 'nodes', 'sensors'])
		expect(m.parts.find((p) => p.name === 'motors')?.troubled).toBe(1)
		expect(m.parts[0]).toMatchObject({ troubled: 2, health: { label: '저하' } })
	})

	test('are the roots when there are several', () => {
		const m = model(snapshot([comp('b', ''), comp('a', '', [lost]), comp('a1', 'a', [stalled])]))
		expect(m.system).toBeUndefined()
		expect(m.parts.map((p) => p.name)).toEqual(['', 'a', 'b'])
		expect(m.sections('').map((s) => s.path)).toEqual([['a'], ['a', 'a1']])
	})
})

suite('sections', () => {
	test('of every part, in the tree order, named by their path', () => {
		const m = model(robot())
		expect(m.sections('').map((s) => s.path)).toEqual([['loop'], ['motors', 'arm'], ['motors', 'head'], ['nodes'], ['sensors']])
	})

	test('of one part, named below it', () => {
		const m = model(robot())
		expect(m.sections('motors').map((s) => s.path)).toEqual([['arm'], ['head']])
		expect(m.sections('sensors').map((s) => s.path)).toEqual([['sensors']])
		expect(m.sections('gone').map((s) => s.key)).toEqual(m.sections('').map((s) => s.key))
	})

	test('take in what no Component holds, under every part only', () => {
		const m = model(snapshot([comp('a', '', [lost]), comp('b', '')], [stalled]))
		expect(m.sections('').map((s) => s.path)).toEqual([['a'], ['구성요소 밖']])
		expect(m.sections('a').map((s) => s.path)).toEqual([['a']])
		// The one system is no part to choose: choosing it is choosing every part.
		const one = model(snapshot([comp('a', '', [lost])], [stalled]))
		expect(one.parts.map((p) => p.name)).toEqual([''])
		expect(one.sections('a').map((s) => s.path)).toEqual([['a'], ['구성요소 밖']])
	})
})

suite('groups', () => {
	test('a rule each, its tiles named by key in counting order, and its normal said', () => {
		const head = model(robot()).sections('motors')[1]
		expect(head?.groups.map((g) => [g.rule, g.normal, g.tiles.map((t) => t.name)])).toEqual([
			['robot.motor_state', '', ['head_2', 'head_10']],
			['robot.motor_temperature', '≤ 65', ['head_2', 'head_10']],
		])
	})

	test('a rule of one Condition with no key is a tile of its own, named by the rule', () => {
		expect(groups([stalled, lost, motor('m1')], new Map()).map((g) => [g.rule, g.tiles.map((t) => t.name)])).toEqual([
			['', ['robot.diag_lost', 'robot.diag_stalled']],
			['robot.motor_state', ['m1']],
		])
	})

	test('a node rule is named by node, and a key on two nodes says which', () => {
		expect(groups([nodeRule('work'), nodeRule('rt')], new Map())[0]?.tiles.map((t) => t.name)).toEqual(['rt', 'work'])
		expect(groups([motor('m1'), cond({ rule: 'robot.motor_state', key: 'm1', node: 'hday' })], new Map())[0]?.tiles.map((t) => t.name)).toEqual([
			'm1 · hday',
			'm1 · rt',
		])
	})
})

suite('troubles', () => {
	test('are what is not normal, the worst first, each once', () => {
		const shared = sensor('tof/tof_0', 'active')
		const m = model(
			snapshot([
				comp('robot', ''),
				comp('a', 'robot', [shared, motor('m1', 'active'), motor('m2')]),
				comp('b', 'robot', [shared, nodeRule('rt', 'unobserved')]),
			]),
		)
		expect(m.troubles.map((t) => [t.tile.name, t.tile.verdict.label])).toEqual([
			['m1', '비정상'],
			['tof/tof_0', '비정상'],
			['rt', '관측 안 됨'],
		])
		expect(m.troubles[1]?.where).toEqual([['a'], ['b']])
	})
})

test('a Condition is found with where it is', () => {
	const m = model(robot())
	expect(m.find('robot.motor_state', 'rt', 'head_2')).toMatchObject({ part: 'motors', where: [['motors', 'head']] })
	expect(m.find('robot.motor_state', 'rt', 'nope')).toBeUndefined()
})

test('a tally counts tiles by what they read as, the worst first', () => {
	const g = groups([motor('a'), motor('b', 'active'), motor('c')], new Map())
	expect(tally(g.flatMap((x) => x.tiles))).toEqual([
		['비정상', 1],
		['정상', 2],
	])
})

test('a name splits from what qualifies it', () => {
	expect(split('robot.motor_state')).toEqual(['robot.', 'motor_state'])
	expect(split('tof/tof_0')).toEqual(['tof/', 'tof_0'])
	expect(split('head_1')).toEqual(['', 'head_1'])
	expect(split('.x')).toEqual(['', '.x'])
	expect(split('x.')).toEqual(['', 'x.'])
})
