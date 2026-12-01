/**
 * One Condition's page: what it is held to and what it reads now, side by
 * side, and then what it reads, where, and by which rule. A node rule's
 * Condition shows the node's canary as well, which is what it judges.
 *
 * @module
 */

import { isFieldSet } from '@bufbuild/protobuf'

import { ConditionSchema, type Condition, type Node } from '../gen/ward/state_pb.js'
import type { Snapshot } from './client.js'
import { describe } from './criteria.js'
import { ago, dur, num } from './format.js'
import type { Found } from './model.js'
import { href } from './route.js'
import { Name, Verdict } from './ui.js'
import { flags, verdict } from './verdict.js'

export function Detail(props: {
	s: Snapshot
	found: Found | undefined
	route: { readonly rule: string; readonly node: string; readonly key: string }
}): React.ReactNode {
	const { s, found, route } = props
	const part = found?.part ?? ''
	const back = (
		<a className="back" href={href({ view: 'overview', part })}>
			← {part !== '' ? part : '전체'}
		</a>
	)
	if (found === undefined) {
		return (
			<article className="detail">
				{back}
				<Title rule={route.rule} k={route.key} />
				<p className="muted">
					Ward에 이 Condition이 지금 없습니다
					{route.node !== '' ? ` (노드 ${route.node})` : ''}. 규칙이나 구성요소의 정의가 바뀌었을 수 있습니다.
				</p>
			</article>
		)
	}

	const c = found.condition
	const now = s.at
	const rule = s.rules.get(c.rule)
	const d = rule !== undefined ? describe(rule) : undefined
	const v = verdict(c)
	const node = s.nodes.find((n) => n.name === c.node)
	return (
		<article className="detail">
			{back}
			{found.where.length > 0 && <div className="where">{found.where.map((p) => p.join(' › ')).join(', ')}</div>}
			<Title rule={c.rule} k={c.key} />
			<div className="verdict-line">
				<Verdict v={v} />
				{v.why !== '' && <span className="muted">{v.why}</span>}
				{flags(c).map((f) => (
					<span key={f} className="flag">
						{f}
					</span>
				))}
			</div>

			<div className="cards">
				<section className="card">
					<h2>정상 조건</h2>
					{d !== undefined && d.normal !== '' ? (
						<div className="big">{d.normal}</div>
					) : (
						<div className="big muted">{rule === undefined ? '정의에 없는 규칙' : '—'}</div>
					)}
					{d !== undefined && d.details.length > 0 && (
						<ul>
							{d.details.map((x) => (
								<li key={x}>{x}</li>
							))}
						</ul>
					)}
				</section>
				<section className="card">
					<h2>현재 값</h2>
					<Current c={c} now={now} />
				</section>
			</div>

			<dl className="facts">
				{d !== undefined && (
					<>
						<dt>읽는 것</dt>
						<dd>{d.subject}</dd>
					</>
				)}
				{c.node !== '' && (
					<>
						<dt>노드</dt>
						<dd>
							{c.node}
							{node !== undefined && <span className="muted"> · {node.observable ? '관측 가능' : `관측 불가 (${node.reason})`}</span>}
						</dd>
					</>
				)}
				{c.source !== '' && (
					<>
						<dt>소스</dt>
						<dd>{c.source}</dd>
					</>
				)}
				{rule !== undefined && (
					<>
						<dt>규칙</dt>
						<dd>
							{rule.kind} · 심각도 {rule.severity}
							{rule.provider !== '' && <span className="muted"> · provider {rule.provider}</span>}
						</dd>
					</>
				)}
				{c.dateChanged !== undefined && (
					<>
						<dt>상태</dt>
						<dd>
							{c.state}, {ago(c.dateChanged, now)}부터
						</dd>
					</>
				)}
			</dl>

			{rule?.kind === 'node' && node !== undefined && <Canary n={node} now={now} />}

			{rule !== undefined && rule.definition !== '' && (
				<details className="definition">
					<summary>정의</summary>
					<pre>{rule.definition}</pre>
				</details>
			)}
		</article>
	)
}

function Title({ rule, k }: { rule: string; k: string }): React.ReactNode {
	return (
		<h1 className="detail-title">
			<span>
				<Name text={rule} />
			</span>
			{k !== '' && <code className="key">{k}</code>}
		</h1>
	)
}

/** What the rule judged last: the state a state rule read, or the value its levels were compared with. */
function Current({ c, now }: { c: Condition; now: Date }): React.ReactNode {
	const value = c.valueState !== '' ? c.valueState : isFieldSet(c, ConditionSchema.field.value) ? num(c.value) : ''
	return (
		<>
			{value !== '' ? <div className="big">{value}</div> : <div className="big muted">—</div>}
			<ul>
				{c.dateEvaluated !== undefined && <li>판정 {ago(c.dateEvaluated, now)}</li>}
				{c.dateValueChanged !== undefined && <li>{ago(c.dateValueChanged, now)}부터 이 값</li>}
				{c.dateSignaled !== undefined && <li>마지막 신호 {ago(c.dateSignaled, now)}</li>}
			</ul>
		</>
	)
}

/** A node's canary: the path from its Collector to Ward, which a node rule judges. */
function Canary({ n, now }: { n: Node; now: Date }): React.ReactNode {
	const c = n.canary
	const last = n.gaps[n.gaps.length - 1]
	return (
		<section className="card canary">
			<h2>canary</h2>
			<ul>
				<li>{n.observable ? '관측 가능' : `관측 불가: ${n.reason}`}</li>
				{c !== undefined && (
					<li>
						보냄 {c.sent.toString()} · 돌아오지 않음 {c.missing.toString()}
						{c.rtt !== undefined && ` · 왕복 ${dur(c.rtt)}`}
					</li>
				)}
				{c !== undefined && c.error !== '' && (
					<li>
						마지막 실패 {ago(c.dateFailed, now)}: {c.error}
					</li>
				)}
				{last !== undefined && (
					<li>
						끊긴 적 {n.gaps.length}번, 마지막은 {ago(last.dateFrom, now)} ({last.reason})
					</li>
				)}
			</ul>
		</section>
	)
}
