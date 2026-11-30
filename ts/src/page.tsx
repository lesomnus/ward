/**
 * The page: what there is (the component tree), what each part is held to
 * (its rules' criteria), what it reads now (each Condition's value), and so
 * whether it is normal. It only reads; Ward asks nobody who they are yet, so
 * an operator's action has no place here until it does.
 *
 * @module
 */

import { isFieldSet } from '@bufbuild/protobuf'
import { useCallback } from 'react'

import { ConditionSchema, type Component, type Condition, type Node, type Rule, type Status } from '../gen/ward/state_pb.js'
import { read, type Snapshot, type Ward } from './client.js'
import { describe } from './criteria.js'
import { ago, clock, num } from './format.js'
import { usePoll } from './poll.js'
import { flags, health, rank, verdict, type Verdict } from './verdict.js'

/** How often the page reads Ward again, in ms. */
const EVERY = 3000

export function Page({ ward }: { ward: Ward }): React.ReactNode {
	const load = useCallback((signal: AbortSignal) => read(ward, signal), [ward])
	const { data, error } = usePoll(load, EVERY)

	if (data === undefined) {
		return (
			<main>
				<header>
					<h1>Ward</h1>
				</header>
				{error !== undefined ? <p className="error">Ward를 읽지 못했습니다: {String(error)}</p> : <p className="muted">읽는 중…</p>}
			</main>
		)
	}
	return <Dashboard s={data} error={error} />
}

function Dashboard({ s, error }: { s: Snapshot; error: unknown }): React.ReactNode {
	const now = s.at
	const names = new Set(s.components.map((c) => c.name))
	const byParent = new Map<string, Component[]>()
	for (const c of s.components) {
		const parent = names.has(c.parent) ? c.parent : ''
		byParent.set(parent, [...(byParent.get(parent) ?? []), c])
	}
	const held = new Set(s.components.flatMap((c) => c.conditions.map(id)))
	const outside = s.conditions.filter((c) => !held.has(id(c)))

	return (
		<main>
			<header>
				<h1>Ward</h1>
				<span className="muted">
					{clock(now)}에 읽음 · {EVERY / 1000}초마다
				</span>
			</header>
			{error !== undefined && <p className="error">마지막 읽기가 실패해 {clock(now)}의 내용을 보여 줍니다: {String(error)}</p>}

			<Nodes nodes={s.nodes} now={now} />

			<section>
				<h2>구성요소</h2>
				{(byParent.get('') ?? []).length === 0 ? (
					<p className="muted">정의된 Component가 없습니다.</p>
				) : (
					sorted(byParent.get('') ?? []).map((c) => <ComponentView key={c.name} c={c} byParent={byParent} rules={s.rules} now={now} />)
				)}
			</section>

			{outside.length > 0 && (
				<section>
					<h2>어느 구성요소에도 속하지 않은 Condition</h2>
					<Conditions cs={outside} rules={s.rules} now={now} />
				</section>
			)}

			<WardStatus status={s.status} now={now} />
		</main>
	)
}

/** id is a Condition's identity: (rule, node, key). */
function id(c: Condition): string {
	return `${c.rule}\u0000${c.node}\u0000${c.key}`
}

function sorted(cs: Component[]): Component[] {
	return [...cs].sort((a, b) => a.name.localeCompare(b.name))
}

const STATES: Readonly<Record<string, string>> = {
	active: '비정상',
	pending: '주의',
	stale: '모름',
	cleared: '회복됨',
	unobserved: '관측 안 됨',
	inactive: '비활성',
}

function ComponentView(props: {
	c: Component
	byParent: ReadonlyMap<string, Component[]>
	rules: ReadonlyMap<string, Rule>
	now: Date
}): React.ReactNode {
	const { c, byParent, rules, now } = props
	const h = health(c.health)
	const children = sorted(byParent.get(c.name) ?? [])
	const counts = Object.entries(c.counts)
		.filter(([, n]) => n > 0n)
		.map(([state, n]) => `${STATES[state] ?? state} ${n}`)
	return (
		<details className="component" open>
			<summary>
				<Badge v={h} /> <strong>{c.name}</strong>
				{counts.length > 0 && <span className="muted small"> {counts.join(' · ')}</span>}
			</summary>
			{c.conditions.length > 0 && <Conditions cs={c.conditions} rules={rules} now={now} />}
			{c.conditions.length === 0 && children.length === 0 && <p className="muted small">속한 Condition이 없습니다.</p>}
			{children.map((child) => (
				<ComponentView key={child.name} c={child} byParent={byParent} rules={rules} now={now} />
			))}
		</details>
	)
}

function Conditions({ cs, rules, now }: { cs: readonly Condition[]; rules: ReadonlyMap<string, Rule>; now: Date }): React.ReactNode {
	const ordered = [...cs].sort(
		(a, b) => rank(a) - rank(b) || a.rule.localeCompare(b.rule) || a.key.localeCompare(b.key) || a.node.localeCompare(b.node),
	)
	return (
		<table className="conditions">
			<thead>
				<tr>
					<th>요소</th>
					<th>정상 조건</th>
					<th>현재 값</th>
					<th>판정</th>
				</tr>
			</thead>
			<tbody>
				{ordered.map((c) => (
					<ConditionRow key={id(c)} c={c} rule={rules.get(c.rule)} now={now} />
				))}
			</tbody>
		</table>
	)
}

function ConditionRow({ c, rule, now }: { c: Condition; rule: Rule | undefined; now: Date }): React.ReactNode {
	const d = rule !== undefined ? describe(rule) : undefined
	const v = verdict(c)
	return (
		<tr className={`tone-${v.tone}`}>
			<td>
				<div>
					<strong>{c.rule}</strong>
					{c.key !== '' && (
						<>
							{' '}
							· <code>{c.key}</code>
						</>
					)}
				</div>
				<div className="muted small">
					{c.node}
					{c.source !== '' && ` · ${c.source}`}
				</div>
				{d !== undefined && <div className="muted small">{d.subject}</div>}
				{rule !== undefined && rule.definition !== '' && (
					<details className="definition">
						<summary>정의</summary>
						<pre>{rule.definition}</pre>
					</details>
				)}
			</td>
			<td>
				{d !== undefined ? (
					<>
						<div className="normal">{d.normal}</div>
						{d.details.length > 0 && (
							<ul className="small muted">
								{d.details.map((x) => (
									<li key={x}>{x}</li>
								))}
							</ul>
						)}
					</>
				) : (
					<span className="muted">규칙 {c.rule}이 지금 정의에 없습니다</span>
				)}
			</td>
			<td>
				<Current c={c} now={now} />
			</td>
			<td>
				<Badge v={v} />
				{v.why !== '' && <div className="small muted">{v.why}</div>}
				{flags(c).map((f) => (
					<span key={f} className="flag">
						{f}
					</span>
				))}
			</td>
		</tr>
	)
}

/** What the rule judged last: the state a state rule read, or the value its levels were compared with. */
function Current({ c, now }: { c: Condition; now: Date }): React.ReactNode {
	const value = c.valueState !== '' ? c.valueState : isFieldSet(c, ConditionSchema.field.value) ? num(c.value) : ''
	return (
		<>
			{value !== '' ? <div className="value">{value}</div> : <div className="muted">—</div>}
			{c.dateEvaluated !== undefined && <div className="small muted">판정 {ago(c.dateEvaluated, now)}</div>}
			{c.dateValueChanged !== undefined && <div className="small muted">{ago(c.dateValueChanged, now)}부터</div>}
			{c.dateSignaled !== undefined && <div className="small muted">마지막 신호 {ago(c.dateSignaled, now)}</div>}
		</>
	)
}

function Nodes({ nodes, now }: { nodes: readonly Node[]; now: Date }): React.ReactNode {
	return (
		<section>
			<h2>노드</h2>
			{nodes.length === 0 ? (
				<p className="muted">설정된 노드가 없습니다.</p>
			) : (
				<ul className="nodes">
					{nodes.map((n) => (
						<li key={n.name}>
							<Badge v={n.observable ? { label: '관측 가능', tone: 'ok', why: '' } : { label: '관측 불가', tone: 'unknown', why: n.reason }} />{' '}
							<strong>{n.name}</strong>
							{!n.observable && n.reason !== '' && <span className="muted"> {n.reason}</span>}
							{n.dateBooted !== undefined && <span className="muted small"> · 부팅 {ago(n.dateBooted, now)}</span>}
						</li>
					))}
				</ul>
			)}
		</section>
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

function Badge({ v }: { v: Verdict }): React.ReactNode {
	return (
		<span className={`badge tone-${v.tone}`} title={v.why}>
			{v.label}
		</span>
	)
}
