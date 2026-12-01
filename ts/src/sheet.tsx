/**
 * The sheet at the bottom: every Condition that is not normal, in one place.
 *
 * Folded, it is a bar that says how many there are, and of what. Opened --
 * tapped, dragged up, or Enter on it -- it lists them, what needs looking at
 * first first, each a link to its page. Esc, the shade behind it, or a drag
 * down folds it again.
 *
 * @module
 */

import { useEffect, useRef, useState } from 'react'

import type { Trouble } from './model.js'
import { condition, href } from './route.js'
import { Dot, Name } from './ui.js'

/** How far a drag on the bar has to go to open or fold the sheet, in px. */
const DRAG = 24

export function Sheet({ troubles }: { troubles: readonly Trouble[] }): React.ReactNode {
	const [open, setOpen] = useState(false)
	const from = useRef<number | undefined>(undefined)
	const dragged = useRef(false)

	useEffect(() => {
		if (!open) {
			return
		}
		const key = (e: KeyboardEvent): void => {
			if (e.key === 'Escape') {
				setOpen(false)
			}
		}
		window.addEventListener('keydown', key)
		return () => window.removeEventListener('keydown', key)
	}, [open])

	const byLabel = new Map<string, Trouble[]>()
	for (const t of troubles) {
		byLabel.set(t.tile.verdict.label, [...(byLabel.get(t.tile.verdict.label) ?? []), t])
	}

	return (
		<>
			{open && <div className="shade" onClick={() => setOpen(false)} />}
			<section className={`sheet${open ? ' open' : ''}`} aria-label="정상이 아닌 요소">
				<button
					type="button"
					className="sheet-bar"
					aria-expanded={open}
					onPointerDown={(e) => {
						from.current = e.clientY
						dragged.current = false
					}}
					onPointerUp={(e) => {
						if (from.current === undefined) {
							return
						}
						const dy = e.clientY - from.current
						from.current = undefined
						if (Math.abs(dy) >= DRAG) {
							dragged.current = true
							setOpen(dy < 0)
						}
					}}
					onClick={() => {
						if (dragged.current) {
							dragged.current = false
							return
						}
						setOpen((o) => !o)
					}}
				>
					<span className="handle" aria-hidden="true" />
					<span className="sheet-title">
						{troubles.length === 0 ? (
							<>
								<Dot tone="ok" /> 정상이 아닌 요소 없음
							</>
						) : (
							<>
								정상이 아닌 요소 <strong>{troubles.length}</strong>
							</>
						)}
					</span>
					<span className="sheet-counts">
						{[...byLabel].map(([label, ts]) => (
							<span key={label} className={`pill tone-${ts[0]?.tile.verdict.tone ?? 'unknown'}`}>
								{label} {ts.length}
							</span>
						))}
						<span className="chevron" aria-hidden="true">
							{open ? '▾' : '▴'}
						</span>
					</span>
				</button>
				{open && (
					<div className="sheet-body">
						{troubles.length === 0 && <p className="muted">모든 요소가 정상입니다.</p>}
						{[...byLabel].map(([label, ts]) => (
							<div className="sheet-group" key={label}>
								<h3>
									{label} {ts.length}
								</h3>
								{ts.map((t) => (
									<Row key={t.tile.id} t={t} done={() => setOpen(false)} />
								))}
							</div>
						))}
					</div>
				)}
			</section>
		</>
	)
}

function Row({ t, done }: { t: Trouble; done: () => void }): React.ReactNode {
	const c = t.tile.condition
	const v = t.tile.verdict
	const where = t.where.map((p) => p.join(' › ')).join(', ')
	return (
		<a className={`trouble tone-${v.tone}`} href={href(condition(c))} onClick={done}>
			<Dot tone={v.tone} />
			<span className="trouble-name">
				<Name text={t.tile.name} />
			</span>
			<span className="trouble-state">{v.why !== '' ? `${v.label} · ${v.why}` : v.label}</span>
			<span className="trouble-sub">
				{c.rule}
				{c.node !== '' && c.node !== t.tile.name && ` · ${c.node}`}
				{where !== '' && ` · ${where}`}
			</span>
		</a>
	)
}
