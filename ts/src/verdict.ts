/**
 * What a Condition and a Component's health mean on the page, as
 * `docs/conditions.md` (8, "대시보드가 읽는 법") draws them.
 *
 * @module
 */

import type { Condition } from '../gen/ward/state_pb.js'

/** How a verdict looks: normal, unknown, abnormal and the like. */
export type Tone = 'ok' | 'nodata' | 'unknown' | 'warn' | 'bad' | 'cleared' | 'info'

export interface Verdict {
	readonly label: string
	readonly tone: Tone
	/** Why, when the label alone does not say: a hold's reason, a level. */
	readonly why: string
}

/** The verdict of c, per the table in docs/conditions.md (8). */
export function verdict(c: Condition): Verdict {
	switch (c.state) {
		case 'unobserved':
			return { label: '관측 안 됨', tone: 'nodata', why: '있어야 하는데 증거가 없다' }
		case 'inactive':
			if (c.held) {
				return { label: '모름', tone: 'unknown', why: c.holdReason }
			}
			return { label: '정상', tone: 'ok', why: '' }
		case 'pending':
			return { label: '주의', tone: 'warn', why: '활성화 조건이 일부 찼다' }
		case 'active':
			return { label: '비정상', tone: severity(c.severity), why: [c.level, c.severity].filter((s) => s !== '').join(' · ') }
		case 'stale':
			return { label: '모름', tone: 'unknown', why: '마지막으로는 비정상이었다' }
		case 'cleared':
			return { label: '회복됨', tone: 'cleared', why: '운영자의 reset을 기다린다' }
		default:
			return { label: c.state, tone: 'unknown', why: '' }
	}
}

function severity(s: string): Tone {
	switch (s) {
		case 'critical':
		case 'error':
			return 'bad'
		case 'warning':
			return 'warn'
		default:
			return 'info'
	}
}

/** What the operators did to c, which changes how it is shown and not its verdict. */
export function flags(c: Condition): string[] {
	const out: string[] = []
	if (c.suppressed) out.push('억제됨')
	if (c.shelved) out.push('보류됨')
	if (c.outOfService) out.push('서비스 제외')
	if (c.issueId.length > 0) out.push('Issue 열림')
	return out
}

/** A Component's health: the worst of what it holds (docs/conditions.md, 8). */
export function health(h: string): Verdict {
	switch (h) {
		case 'unhealthy':
			return { label: '비정상', tone: 'bad', why: 'error·critical인 Issue가 열려 있다' }
		case 'unknown':
			return { label: '모름', tone: 'unknown', why: '판정을 보류했거나 노드를 관측할 수 없다' }
		case 'degraded':
			return { label: '저하', tone: 'warn', why: 'warning인 Issue가 열려 있다' }
		case 'no_data':
			return { label: '데이터 없음', tone: 'nodata', why: '관측 안 된 Condition이 있다' }
		case 'healthy':
			return { label: '정상', tone: 'ok', why: '' }
		default:
			return { label: h, tone: 'unknown', why: '' }
	}
}

/** The order to list a Component's Conditions in: what needs looking at first. */
export function rank(c: Condition): number {
	switch (verdict(c).tone) {
		case 'bad':
			return 0
		case 'warn':
			return 1
		case 'unknown':
			return 2
		case 'nodata':
			return 3
		case 'cleared':
			return 4
		case 'info':
			return 5
		default:
			return 6
	}
}
