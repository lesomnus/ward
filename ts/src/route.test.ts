import { expect, test } from 'vitest'

import { HOME, href, parse, type Route } from './route.js'

test('a view and its link go both ways', () => {
	const routes: Route[] = [
		HOME,
		{ view: 'overview', part: '모터' },
		{ view: 'overview', part: 'a/b c' },
		{ view: 'condition', rule: 'robot.sensor_state', node: 'rt', key: 'tof/tof_0' },
		{ view: 'condition', rule: 'robot.diag_lost', node: 'rt', key: '' },
		{ view: 'condition', rule: 'node.unobservable', node: '', key: '' },
	]
	for (const r of routes) {
		expect(parse(href(r))).toEqual(r)
	}
	expect(href(HOME)).toBe('#/')
	expect(href({ view: 'overview', part: '모터' })).toBe('#/part/%EB%AA%A8%ED%84%B0')
})

test('anything else is every part', () => {
	for (const h of ['', '#', '#/', '#/nope', '#/part/', '#/part/a/b', '#/condition/r/n', '#/condition//n/k', '#/condition/%E0/n/k']) {
		expect(parse(h)).toEqual(HOME)
	}
})
