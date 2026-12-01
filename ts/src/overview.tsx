/**
 * The overview: a section for each part that holds Conditions, and in it a
 * tile for each Condition, with its name and its verdict and nothing more. A
 * tile opens the Condition's page (detail.tsx), which says the rest.
 *
 * Sections keep the tree's order rather than sorting what is wrong first, so
 * that a part stays where it was while its state changes. What is wrong is
 * gathered in the sheet instead (sheet.tsx).
 *
 * @module
 */

import { condition, href } from './route.js'
import { tally, worst, type Model, type Section, type Tile } from './model.js'
import { Dot, Name } from './ui.js'

export function Overview({ m, part }: { m: Model; part: string }): React.ReactNode {
	const sections = m.sections(part)
	if (sections.length === 0) {
		return <p className="muted empty">{part === '' ? '정의된 Component가 없습니다.' : `${part} 아래에 Condition이 없습니다.`}</p>
	}
	return (
		<>
			{sections.map((s) => (
				<SectionView key={s.key} s={s} />
			))}
		</>
	)
}

function SectionView({ s }: { s: Section }): React.ReactNode {
	const tiles = s.groups.flatMap((g) => g.tiles)
	const h = worst(tiles.map((t) => t.verdict))
	return (
		<section className="section">
			<h2>
				<Dot tone={h.tone} />
				<span className="path">
					{s.path.map((p, i) => (
						<span key={`${i}:${p}`} className={i < s.path.length - 1 ? 'crumb' : undefined}>
							{p}
						</span>
					))}
				</span>
				<span className="tally">{tally(tiles).map(([label, n]) => `${label} ${n}`).join(' · ')}</span>
			</h2>
			{s.groups.map((g) => (
				<div className="group" key={g.rule}>
					{g.rule !== '' && (
						<div className="group-label">
							<span>
								<Name text={g.rule} />
							</span>
							{g.normal !== '' && <span>정상: {g.normal}</span>}
						</div>
					)}
					<div className="grid">
						{g.tiles.map((t) => (
							<TileView key={t.id} t={t} />
						))}
					</div>
				</div>
			))}
		</section>
	)
}

function TileView({ t }: { t: Tile }): React.ReactNode {
	const c = t.condition
	const what = [c.rule, c.key, c.node].filter((x) => x !== '').join(' · ')
	const how = t.verdict.why !== '' ? `${t.verdict.label} (${t.verdict.why})` : t.verdict.label
	return (
		<a className={`tile tone-${t.verdict.tone}`} href={href(condition(c))} title={`${what}\n${how}`}>
			<span className="tile-name">
				<Name text={t.name} />
			</span>
			<span className="tile-state">
				<Dot tone={t.verdict.tone} />
				{t.verdict.label}
			</span>
		</a>
	)
}
