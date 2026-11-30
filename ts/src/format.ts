/**
 * Numbers, durations and times as the page writes them.
 *
 * @module
 */

import { durationMs, timestampDate, type Duration, type Timestamp } from '@bufbuild/protobuf/wkt'

/**
 * A value as judged: whole numbers as they are, small ones to four
 * significant digits (a loop period of 0.001041 s stays readable), larger ones
 * to a decimal or two.
 */
export function num(v: number): string {
	if (!Number.isFinite(v)) {
		return String(v)
	}
	if (Number.isInteger(v)) {
		return String(v)
	}
	const a = Math.abs(v)
	if (a >= 100) {
		return String(Number(v.toFixed(1)))
	}
	if (a >= 1) {
		return String(Number(v.toFixed(2)))
	}
	return String(Number(v.toPrecision(4)))
}

/** A duration in the largest units that say it: 6초, 1분 30초, 2시간. */
export function dur(d: Duration | undefined): string {
	if (d === undefined) {
		return ''
	}
	return ms(durationMs(d))
}

/**
 * A duration in its two largest units, which is as exact as a person reads
 * one: 6초, 1분 30초, 2시간, 28일 10시간.
 */
export function ms(total: number): string {
	if (total === 0) {
		return '0초'
	}
	if (total < 1000) {
		return `${total}ms`
	}
	let s = Math.round(total / 1000)
	const d = Math.floor(s / 86400)
	s -= d * 86400
	const h = Math.floor(s / 3600)
	s -= h * 3600
	const m = Math.floor(s / 60)
	s -= m * 60
	const units: [number, string][] = [
		[d, '일'],
		[h, '시간'],
		[m, '분'],
		[s, '초'],
	]
	const first = units.findIndex(([n]) => n > 0)
	return units
		.slice(first, first + 2)
		.filter(([n]) => n > 0)
		.map(([n, u]) => `${n}${u}`)
		.join(' ')
}

/** How long ago t was, from now: 3초 전, 2분 전. Nothing for an unset time. */
export function ago(t: Timestamp | undefined, now: Date): string {
	if (t === undefined) {
		return ''
	}
	const d = now.getTime() - timestampDate(t).getTime()
	if (d < 1000) {
		return '방금'
	}
	return `${ms(Math.floor(d / 1000) * 1000)} 전`
}

/** A time of day, for when the page last read Ward: 16:08:04. */
export function clock(t: Date): string {
	const two = (n: number) => String(n).padStart(2, '0')
	return `${two(t.getHours())}:${two(t.getMinutes())}:${two(t.getSeconds())}`
}
