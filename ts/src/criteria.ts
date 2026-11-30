/**
 * What a rule is held to, in words: the thing it reads, the values or states
 * it calls normal, and the details that decide when that changes.
 *
 * It reads `Rule.criteria`, which Ward fills from the definition. The page
 * never interprets a definition itself: Ward is the one place that says what
 * a rule means, and a second reading here could only disagree with it.
 *
 * @module
 */

import { isFieldSet } from '@bufbuild/protobuf'

import { CriteriaLevelSchema, CriteriaSchema, type Criteria, type CriteriaLevel, type Rule } from '../gen/ward/state_pb.js'
import { dur, num } from './format.js'

/**
 * The fields Ward leaves unset when the definition does not bound or say
 * them. They read as 0 all the same -- protobuf-es keeps a field's presence
 * apart from its value -- so whether one was set is asked, never inferred.
 */
function present(c: Criteria, field: 'normalMin' | 'normalMax' | 'deadband' | 'relativeToConstant'): number | undefined {
	return isFieldSet(c, CriteriaSchema.field[field]) ? c[field] : undefined
}

function bound(l: CriteriaLevel, field: 'above' | 'below'): number | undefined {
	return isFieldSet(l, CriteriaLevelSchema.field[field]) ? l[field] : undefined
}

export interface Described {
	/** What is judged, e.g. "robot.motor.temperature의 6초 마지막 값". */
	readonly subject: string

	/** The normal condition in a line, e.g. "≤ 65", "ok, off 중 하나". */
	readonly normal: string

	/** What else decides the verdict: levels, deadband, timing, release. */
	readonly details: readonly string[]
}

const OF: Readonly<Record<string, string>> = {
	last: '마지막 값',
	avg: '평균',
	min: '최솟값',
	max: '최댓값',
	rate: '초당 증가율',
	change: '변화량',
	points: '데이터 포인트 수',
	resets: '재시작 수',
}

const ACROSS: Readonly<Record<string, string>> = {
	sum: '합',
	avg: '평균',
	min: '최솟값',
	max: '최댓값',
}

/** describe says what rule is held to. A rule Ward sent no criteria for has none to say. */
export function describe(rule: Rule): Described {
	const c = rule.criteria
	if (c === undefined) {
		return { subject: rule.id, normal: '', details: [] }
	}
	const d = ((): Described => {
		switch (rule.kind) {
			case 'metric':
				return c.normalStates.length > 0 || c.stateFrom !== '' ? state(c) : limit(c)
			case 'log':
				return log(rule, c)
			case 'node':
				return node(c)
			case 'composite':
				return composite(c)
			default:
				return { subject: rule.id, normal: '', details: [] }
		}
	})()
	if (c.suppressWhen !== '') {
		return { ...d, details: [...d.details, `억제: ${c.suppressWhen}`] }
	}
	return d
}

/** The value a metric rule judges: of over window, the series combined by across. */
function value(c: Criteria): string {
	const what = c.metricMatch !== '' ? `${c.metric} ${c.metricMatch}` : c.metric
	const of = OF[c.of] ?? c.of
	const window = dur(c.window)
	let s = window !== '' ? `${what}의 ${window} ${of}` : `${what}의 ${of}`
	const across = ACROSS[c.across]
	if (across !== undefined) {
		s += ` (series ${across})`
	}
	return s
}

function limit(c: Criteria): Described {
	let subject = value(c)
	if (c.relativeToMetric !== '') {
		subject += ` − ${c.relativeToMetric}`
	} else {
		const k = present(c, 'relativeToConstant')
		if (k !== undefined) {
			subject += ` − ${num(k)}`
		}
	}
	const details = c.levels.map(level)
	const deadband = present(c, 'deadband')
	if (deadband !== undefined && deadband !== 0) {
		details.push(`단계를 벗어나려면 경계에서 ${num(deadband)} 더 돌아와야 함`)
	}
	details.push(...timing(c))
	return { subject, normal: range(c), details }
}

/**
 * The values no level holds for, as Ward worked them out: both ends are
 * inclusive, since a level holds only past its bound.
 */
export function range(c: Criteria): string {
	const lo = present(c, 'normalMin')
	const hi = present(c, 'normalMax')
	if (lo !== undefined && hi !== undefined) {
		return lo > hi ? '정상 범위 없음' : `${num(lo)} ~ ${num(hi)}`
	}
	if (lo !== undefined) {
		return `≥ ${num(lo)}`
	}
	if (hi !== undefined) {
		return `≤ ${num(hi)}`
	}
	return '항상 (단계 없음)'
}

/** One band of a limit: where it holds, and the severity it opens with. */
export function level(l: CriteriaLevel): string {
	const where: string[] = []
	const below = bound(l, 'below')
	const above = bound(l, 'above')
	if (below !== undefined) where.push(`< ${num(below)}`)
	if (above !== undefined) where.push(`> ${num(above)}`)
	return `${l.name}: ${where.join(' 또는 ')} → ${l.severity}`
}

function state(c: Criteria): Described {
	const from = c.stateFrom === 'value' ? '값' : `${c.stateFrom} attribute`
	const subject = `${value(c)}의 상태 (${from})`
	const details: string[] = []
	for (const [s, severity] of Object.entries(c.abnormalStates).sort(([a], [b]) => a.localeCompare(b))) {
		details.push(`${s} → ${severity}`)
	}
	if (c.otherSeverity !== '') {
		details.push(`그 밖의 상태 → ${c.otherSeverity}`)
	}
	details.push(...timing(c))
	return { subject, normal: `${c.normalStates.join(', ')} 중 하나`, details }
}

function log(rule: Rule, c: Criteria): Described {
	const subject = `${rule.source} 로그 ${c.match !== '' ? c.match : '(모든 레코드)'}`
	const within = dur(c.within)
	let normal: string
	if (c.count <= 1n) {
		normal = '맞는 레코드 없음'
	} else if (within !== '') {
		normal = `${within} 안에 ${c.count}번 미만`
	} else {
		normal = `${c.count}번 미만`
	}
	const details: string[] = []
	if (c.release !== '') {
		details.push(`해제: ${c.release}`)
	}
	const after = dur(c.resolveAfter)
	if (after !== '') {
		details.push(`${after} 동안 없으면 해제`)
	}
	return { subject, normal, details }
}

function node(c: Criteria): Described {
	const details: string[] = []
	const unobservable = dur(c.unobservableFor)
	if (unobservable !== '') {
		details.push(`${unobservable} 동안 관측할 수 없으면 활성`)
	}
	const observable = dur(c.observableFor)
	if (observable !== '') {
		details.push(`${observable} 동안 관측되면 해제`)
	}
	return { subject: '노드에서 Ward까지 오는 경로 (canary)', normal: '관측 가능', details }
}

function composite(c: Criteria): Described {
	return { subject: '다른 규칙의 Condition 조합', normal: `거짓: ${c.when}`, details: timing(c) }
}

function timing(c: Criteria): string[] {
	const out: string[] = []
	const activate = dur(c.activateFor)
	if (activate !== '' && activate !== '0초') {
		out.push(`${activate} 지속되면 활성`)
	}
	const resolve = dur(c.resolveFor)
	if (resolve !== '' && resolve !== '0초') {
		out.push(`${resolve} 동안 정상이면 해제`)
	}
	return out
}
