import { create, type MessageInitShape } from '@bufbuild/protobuf'
import { expect, test } from 'vitest'

import { ConditionSchema } from '../gen/ward/state_pb.js'
import { flags, health, verdict } from './verdict.js'

const cond = (c: MessageInitShape<typeof ConditionSchema>) => create(ConditionSchema, { rule: 'r', node: 'n', ...c })

// The table in docs/conditions.md (8), row by row.
test('a Condition reads as the table says', () => {
	expect(verdict(cond({ state: 'unobserved' }))).toMatchObject({ label: '관측 안 됨', tone: 'nodata' })
	expect(verdict(cond({ state: 'inactive' }))).toMatchObject({ label: '정상', tone: 'ok' })
	expect(verdict(cond({ state: 'inactive', held: true, holdReason: 'no data' }))).toEqual({
		label: '모름',
		tone: 'unknown',
		why: 'no data',
	})
	expect(verdict(cond({ state: 'pending' }))).toMatchObject({ label: '주의', tone: 'warn' })
	expect(verdict(cond({ state: 'active', level: 'hot', severity: 'error' }))).toEqual({
		label: '비정상',
		tone: 'bad',
		why: 'hot · error',
	})
	expect(verdict(cond({ state: 'active', severity: 'warning' }))).toMatchObject({ tone: 'warn', why: 'warning' })
	expect(verdict(cond({ state: 'stale' }))).toMatchObject({ label: '모름', tone: 'unknown' })
	expect(verdict(cond({ state: 'cleared' }))).toMatchObject({ label: '회복됨', tone: 'cleared' })
})

test('what operators did shows beside the verdict', () => {
	expect(flags(cond({ suppressed: true, shelved: true, issueId: new Uint8Array([1]) }))).toEqual([
		'억제됨',
		'보류됨',
		'Issue 열림',
	])
	expect(flags(cond({}))).toEqual([])
})

test("a Component's health", () => {
	expect(health('unhealthy').tone).toBe('bad')
	expect(health('unknown').tone).toBe('unknown')
	expect(health('degraded').tone).toBe('warn')
	expect(health('no_data').tone).toBe('nodata')
	expect(health('healthy')).toMatchObject({ label: '정상', tone: 'ok' })
})
