import { create, type MessageInitShape } from '@bufbuild/protobuf'
import { durationFromMs } from '@bufbuild/protobuf/wkt'
import { describe as suite, expect, test } from 'vitest'

import { CriteriaLevelSchema, CriteriaSchema, RuleSchema } from '../gen/ward/state_pb.js'
import { describe, range } from './criteria.js'
import { ms, num } from './format.js'

const s = (n: number) => durationFromMs(n * 1000)

function rule(kind: string, criteria: MessageInitShape<typeof CriteriaSchema>, source = 'controller') {
	return create(RuleSchema, { id: 'r', kind, source, criteria: create(CriteriaSchema, criteria) })
}

suite('a limit', () => {
	test('reads what it judges, the values it calls normal, and its levels', () => {
		const d = describe(
			rule('metric', {
				metric: 'robot.motor.temperature',
				metricMatch: '{motor.kind: arm}',
				of: 'last',
				window: s(6),
				across: 'max',
				levels: [
					create(CriteriaLevelSchema, { name: 'hot', severity: 'error', above: 80 }),
					create(CriteriaLevelSchema, { name: 'warm', severity: 'warning', above: 65 }),
				],
				normalMax: 65,
				deadband: 2,
				activateFor: s(10),
				resolveFor: s(0),
			}),
		)
		expect(d.subject).toBe('robot.motor.temperature {motor.kind: arm}의 6초 마지막 값 (series 최댓값)')
		expect(d.normal).toBe('≤ 65')
		expect(d.details).toEqual([
			'hot: > 80 → error',
			'warm: > 65 → warning',
			'단계를 벗어나려면 경계에서 2 더 돌아와야 함',
			'10초 지속되면 활성',
		])
	})

	test('bounded from below', () => {
		const d = describe(
			rule('metric', {
				metric: 'rt.cycles',
				of: 'rate',
				window: s(8),
				across: 'sum',
				levels: [create(CriteriaLevelSchema, { name: 'slow', severity: 'warning', below: 900 })],
				normalMin: 900,
			}),
		)
		expect(d.subject).toBe('rt.cycles의 8초 초당 증가율 (series 합)')
		expect(d.normal).toBe('≥ 900')
		expect(d.details).toEqual(['slow: < 900 → warning'])
	})

	test('a deviation from another metric', () => {
		const d = describe(
			rule('metric', {
				metric: 'cooling.temperature',
				of: 'last',
				window: s(10),
				across: 'avg',
				relativeToMetric: 'cooling.setpoint',
				normalMin: -5,
				normalMax: 5,
			}),
		)
		expect(d.subject).toBe('cooling.temperature의 10초 마지막 값 (series 평균) − cooling.setpoint')
		expect(d.normal).toBe('-5 ~ 5')
	})

	test('no values, or no levels at all', () => {
		expect(range(create(CriteriaSchema, { normalMin: 10, normalMax: 5 }))).toBe('정상 범위 없음')
		expect(range(create(CriteriaSchema, {}))).toBe('항상 (단계 없음)')
	})
})

test('a state rule', () => {
	const d = describe(
		rule('metric', {
			metric: 'robot.motor.state',
			of: 'last',
			window: s(6),
			across: 'max',
			stateFrom: 'motor.state',
			normalStates: ['ok', 'off'],
			abnormalStates: { error: 'error', disconnected: 'error' },
			otherSeverity: 'warning',
		}),
	)
	expect(d.subject).toBe('robot.motor.state의 6초 마지막 값 (series 최댓값)의 상태 (motor.state attribute)')
	expect(d.normal).toBe('ok, off 중 하나')
	expect(d.details).toEqual(['disconnected → error', 'error → error', '그 밖의 상태 → warning'])
})

suite('a log rule', () => {
	test('a count within a window', () => {
		const d = describe(
			rule(
				'log',
				{
					match: '{attributes: {error.type: timeout}, severity: {gte: error}}',
					count: 3n,
					within: s(10),
					resolveAfter: s(30),
					suppressWhen: '{rule: robot.unobservable}',
				},
				'uplink',
			),
		)
		expect(d.subject).toBe('uplink 로그 {attributes: {error.type: timeout}, severity: {gte: error}}')
		expect(d.normal).toBe('10초 안에 3번 미만')
		expect(d.details).toEqual(['30초 동안 없으면 해제', '억제: {rule: robot.unobservable}'])
	})

	test('once, until released', () => {
		const d = describe(rule('log', { match: '{severity: {gte: error}}', count: 1n, release: '{attributes: {active: false}}' }))
		expect(d.normal).toBe('맞는 레코드 없음')
		expect(d.details).toEqual(['해제: {attributes: {active: false}}'])
	})
})

test('a node rule', () => {
	const d = describe(rule('node', { unobservableFor: s(10), observableFor: s(15) }))
	expect(d.normal).toBe('관측 가능')
	expect(d.details).toEqual(['10초 동안 관측할 수 없으면 활성', '15초 동안 관측되면 해제'])
})

test('a composite rule', () => {
	const d = describe(rule('composite', { when: '{all: [{rule: a}, {rule: b}]}', activateFor: s(5), resolveFor: s(10) }))
	expect(d.normal).toBe('거짓: {all: [{rule: a}, {rule: b}]}')
	expect(d.details).toEqual(['5초 지속되면 활성', '10초 동안 정상이면 해제'])
})

test('numbers and durations', () => {
	expect(num(65)).toBe('65')
	expect(num(9.876)).toBe('9.88')
	expect(num(123.456)).toBe('123.5')
	expect(num(0.001041029)).toBe('0.001041')
	expect(ms(90_000)).toBe('1분 30초')
	expect(ms(7_200_000)).toBe('2시간')
	expect(ms(250)).toBe('250ms')
	expect(ms((682 * 3600 + 55 * 60 + 22) * 1000)).toBe('28일 10시간')
	expect(ms(3_601_000)).toBe('1시간')
})
