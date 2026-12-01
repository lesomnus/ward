/**
 * Where the page is: the overview of every part or of one, or the page of one
 * Condition.
 *
 * It is kept in the URL's fragment. The browser's back and forward move
 * through it, a link opens the same view, and the server that serves the page
 * is asked for nothing new: the page does not know the path it is mounted at
 * (main.tsx), and a fragment never reaches the server.
 *
 * @module
 */

import { useEffect, useState } from 'react'

export type Route =
	| {
			readonly view: 'overview'
			/** The part chosen: a Component's name, or '' for all of them. */
			readonly part: string
	  }
	| {
			readonly view: 'condition'
			readonly rule: string
			readonly node: string
			readonly key: string
	  }

/** The overview of every part. */
export const HOME: Route = { view: 'overview', part: '' }

/** The page of the Condition (rule, node, key). */
export function condition(c: { readonly rule: string; readonly node: string; readonly key: string }): Route {
	return { view: 'condition', rule: c.rule, node: c.node, key: c.key }
}

/**
 * parse reads a fragment, `#/`, `#/part/<name>` or
 * `#/condition/<rule>/<node>/<key>`, each segment percent-encoded. Anything
 * else, a mistyped link included, is the overview of every part.
 */
export function parse(hash: string): Route {
	let parts: string[]
	try {
		parts = hash.replace(/^#\/?/, '').split('/').map(decodeURIComponent)
	} catch {
		return HOME
	}
	const [kind, a, b, c] = parts
	if (kind === 'part' && parts.length === 2 && a !== undefined && a !== '') {
		return { view: 'overview', part: a }
	}
	if (kind === 'condition' && parts.length === 4 && a !== undefined && a !== '' && b !== undefined && c !== undefined) {
		return { view: 'condition', rule: a, node: b, key: c }
	}
	return HOME
}

/** href is the fragment of r: what a link to it says. */
export function href(r: Route): string {
	switch (r.view) {
		case 'overview':
			return r.part === '' ? '#/' : `#/part/${encodeURIComponent(r.part)}`
		case 'condition':
			return `#/condition/${[r.rule, r.node, r.key].map(encodeURIComponent).join('/')}`
	}
}

/** useRoute is where the page is now, again whenever the fragment changes. */
export function useRoute(): Route {
	const [route, setRoute] = useState(() => parse(window.location.hash))
	useEffect(() => {
		const changed = (): void => setRoute(parse(window.location.hash))
		window.addEventListener('hashchange', changed)
		return () => window.removeEventListener('hashchange', changed)
	}, [])
	return route
}
