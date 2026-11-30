/**
 * Reading again every few seconds, which is how this page stays current: what
 * it reads has no watch (see `client.ts`).
 *
 * @module
 */

import { useEffect, useState } from 'react'

export interface Polled<T> {
	/** The last answer, kept while a later read fails. */
	readonly data: T | undefined
	/** Why the last read failed; undefined once one succeeds again. */
	readonly error: unknown
}

/**
 * usePoll calls read now and every `every` ms after the last one finished. A
 * hidden tab is not read: the page answers to whoever is looking at it, and a
 * read the moment it is shown again catches it up.
 */
export function usePoll<T>(read: (signal: AbortSignal) => Promise<T>, every: number): Polled<T> {
	const [state, setState] = useState<Polled<T>>({ data: undefined, error: undefined })

	useEffect(() => {
		let stopped = false
		let timer: ReturnType<typeof setTimeout> | undefined
		let inflight: AbortController | undefined

		const tick = async (): Promise<void> => {
			timer = undefined
			if (document.hidden) {
				return
			}
			inflight = new AbortController()
			try {
				const data = await read(inflight.signal)
				if (!stopped) {
					setState({ data, error: undefined })
				}
			} catch (error) {
				if (!stopped) {
					setState((s) => ({ data: s.data, error }))
				}
			} finally {
				inflight = undefined
				if (!stopped) {
					timer = setTimeout(() => void tick(), every)
				}
			}
		}
		const shown = (): void => {
			if (!document.hidden && timer === undefined && inflight === undefined) {
				void tick()
			}
		}

		void tick()
		document.addEventListener('visibilitychange', shown)
		return () => {
			stopped = true
			document.removeEventListener('visibilitychange', shown)
			if (timer !== undefined) {
				clearTimeout(timer)
			}
			inflight?.abort()
		}
	}, [read, every])

	return state
}
