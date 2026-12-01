/**
 * The small pieces every view draws with.
 *
 * @module
 */

import { Fragment } from 'react'

import { split } from './model.js'
import type { Tone, Verdict } from './verdict.js'

/** A dot in a verdict's color. */
export function Dot({ tone }: { tone: Tone }): React.ReactNode {
	return <i className={`dot tone-${tone}`} aria-hidden="true" />
}

/** A verdict as a label in its color, why on hover. */
export function Verdict({ v }: { v: Verdict }): React.ReactNode {
	return (
		<span className={`verdict tone-${v.tone}`} title={v.why}>
			<Dot tone={v.tone} />
			{v.label}
		</span>
	)
}

/**
 * A name with what qualifies it set quieter: "robot." before "motor_state".
 * A name too long for its line breaks after a separator -- left_wheel_|joint
 * -- rather than wherever the line ends.
 */
export function Name({ text }: { text: string }): React.ReactNode {
	const [qualifier, name] = split(text)
	return (
		<>
			{qualifier !== '' && (
				<>
					<span className="qual">{breakable(qualifier)}</span>
					<wbr />
				</>
			)}
			<span className="name">{breakable(name)}</span>
		</>
	)
}

function breakable(s: string): React.ReactNode {
	return s.split(/(?<=[_./-])/).map((part, i) => (
		<Fragment key={i}>
			{i > 0 && <wbr />}
			{part}
		</Fragment>
	))
}
