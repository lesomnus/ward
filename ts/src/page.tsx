/**
 * The page. At the top, a row each: whether each node can be observed, and
 * the parts to choose from. Under them, the overview -- a section of tiles for
 * each part that holds Conditions, one tile a Condition with its name and its
 * verdict (overview.tsx) -- or, once a tile is opened, that Condition's page:
 * what is normal, what it reads now, and why (detail.tsx). The sheet at the
 * bottom gathers whatever is not normal (sheet.tsx).
 *
 * It only reads; Ward asks nobody who they are yet, so an operator's action
 * has no place here until it does.
 *
 * @module
 */

import { useCallback, useEffect, useLayoutEffect, useMemo, useRef } from 'react'

import type { Node, Status } from '../gen/ward/state_pb.js'
import { read, type Snapshot, type Ward } from './client.js'
import { Detail } from './detail.js'
import { ago, clock } from './format.js'
import { model, type Model } from './model.js'
import { Overview } from './overview.js'
import { usePoll } from './poll.js'
import { href, useRoute, type Route } from './route.js'
import { Sheet } from './sheet.js'
import { Dot } from './ui.js'
import { health, type Tone } from './verdict.js'

/** How often the page reads Ward again, in ms. */
const EVERY = 3000

export function Page({ ward }: { ward: Ward }): React.ReactNode {
	const load = useCallback((signal: AbortSignal) => read(ward, signal), [ward])
	const { data, error } = usePoll(load, EVERY)
	const route = useRoute()
	useScroll(route)

	if (data === undefined) {
		return (
			<main>
				<header className="bar">
					<h1>Ward</h1>
				</header>
				{error !== undefined ? <p className="error">Ward를 읽지 못했습니다: {String(error)}</p> : <p className="muted">읽는 중…</p>}
			</main>
		)
	}
	return <Loaded s={data} error={error} route={route} />
}

function Loaded({ s, error, route }: { s: Snapshot; error: unknown; route: Route }): React.ReactNode {
	const m = useMemo(() => model(s), [s])
	const found = route.view === 'condition' ? m.find(route.rule, route.node, route.key) : undefined
	// A part there is no Component for, from an old link, is every part.
	const part = route.view === 'overview' ? (m.parts.some((p) => p.name === route.part) ? route.part : '') : (found?.part ?? '')

	return (
		<>
			<div className="top">
				<header className="bar">
					<h1>Ward</h1>
					{m.system !== undefined && (
						<span className="system" title={health(m.system.health).label}>
							<Dot tone={health(m.system.health).tone} />
							{m.system.name}
						</span>
					)}
					<span className="muted small">
						{clock(s.at)}에 읽음 · {EVERY / 1000}초마다
					</span>
				</header>
				<Nodes nodes={s.nodes} now={s.at} />
				<Parts m={m} chosen={part} />
			</div>
			<main>
				{error !== undefined && (
					<p className="error">
						마지막 읽기가 실패해 {clock(s.at)}의 내용을 보여 줍니다: {String(error)}
					</p>
				)}
				{route.view === 'overview' ? <Overview m={m} part={part} /> : <Detail s={s} found={found} route={route} />}
				{route.view === 'overview' && <WardStatus status={s.status} now={s.at} />}
			</main>
			<Sheet troubles={m.troubles} />
		</>
	)
}

function Nodes({ nodes, now }: { nodes: readonly Node[]; now: Date }): React.ReactNode {
	return (
		<div className="row" role="list" aria-label="노드">
			<span className="row-label">노드</span>
			{nodes.length === 0 && <span className="muted small">설정된 노드가 없습니다</span>}
			{nodes.map((n) => {
				const tone = nodeTone(n)
				const booted = n.dateBooted !== undefined ? `, 부팅 ${ago(n.dateBooted, now)}` : ''
				return (
					<span key={n.name} role="listitem" className="chip" title={n.observable ? `관측 가능${booted}` : `관측 불가: ${n.reason}`}>
						<Dot tone={tone} />
						{n.name}
						{!n.observable && <span className="chip-note">{n.reason}</span>}
					</span>
				)
			})}
		</div>
	)
}

/**
 * A node Ward cannot observe is in trouble, unless Ward is only starting to
 * look at it or seeing it come back.
 */
function nodeTone(n: Node): Tone {
	if (n.observable) {
		return 'ok'
	}
	return /starting|recovering/.test(n.reason) ? 'unknown' : 'bad'
}

function Parts({ m, chosen }: { m: Model; chosen: string }): React.ReactNode {
	// The row scrolls sideways on a narrow screen; the part chosen stays in it.
	const here = useRef<HTMLAnchorElement>(null)
	useEffect(() => {
		here.current?.scrollIntoView({ block: 'nearest', inline: 'nearest' })
	}, [chosen])

	return (
		<nav className="row" aria-label="구성요소">
			<span className="row-label">구성요소</span>
			{m.parts.map((p) => {
				const isChosen = p.name === chosen
				return (
					<a
						key={p.name === '' ? '\u0000' : p.name}
						ref={isChosen ? here : undefined}
						className={`chip link${isChosen ? ' chosen' : ''}`}
						href={href({ view: 'overview', part: p.name })}
						aria-current={isChosen ? 'page' : undefined}
						title={p.health.label}
					>
						<Dot tone={p.health.tone} />
						{p.name === '' ? '전체' : p.name}
						{p.troubled > 0 && <span className={`count tone-${p.health.tone === 'ok' ? 'unknown' : p.health.tone}`}>{p.troubled}</span>}
					</a>
				)
			})}
		</nav>
	)
}

function WardStatus({ status, now }: { status: Status; now: Date }): React.ReactNode {
	const parts = [
		status.dateStarted !== undefined ? `시작 ${ago(status.dateStarted, now)}` : '',
		`큐 ${status.queued}/${status.queueSize}`,
		`늦은 신호 ${status.late}`,
		`tick 초과 ${status.overruns}`,
	].filter((p) => p !== '')
	return (
		<footer className="muted small">
			<div>Ward: {parts.join(' · ')}</div>
			{status.unknownHosts.length > 0 && <div>모르는 호스트: {status.unknownHosts.join(', ')}</div>}
			{status.silentSources.length > 0 && <div>조용한 소스: {status.silentSources.join(', ')}</div>}
		</footer>
	)
}

/**
 * useScroll puts a view back where it was scrolled to when it is shown again,
 * and a view not seen yet at its top: a Condition's page opens at its title,
 * and back from it, the overview is where it was left. The page reads again
 * every few seconds, which redraws it, so the position is kept here rather
 * than left to the browser.
 */
function useScroll(route: Route): void {
	const key = href(route)
	const at = useRef(new Map<string, number>())
	const shown = useRef(key)

	useEffect(() => {
		window.history.scrollRestoration = 'manual'
		const scrolled = (): void => {
			at.current.set(shown.current, window.scrollY)
		}
		window.addEventListener('scroll', scrolled, { passive: true })
		return () => window.removeEventListener('scroll', scrolled)
	}, [])

	useLayoutEffect(() => {
		if (shown.current === key) {
			return
		}
		shown.current = key
		window.scrollTo(0, at.current.get(key) ?? 0)
	}, [key])
}
