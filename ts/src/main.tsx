/**
 * Where the page starts.
 *
 * It is served beside Ward's API, on the same origin -- the ward exporter puts
 * it on Ward's http listener -- so it calls where it was loaded from, and the
 * listener names no origins for it. That is the page's own path too: behind a
 * proxy that mounts it under a prefix (/x/ward/) the calls go under the same
 * prefix, which the proxy strips for both. `npm run dev` sends the calls on to
 * a Ward instead (vite.config.ts), which keeps it one origin as far as the page
 * knows.
 *
 * @module
 */

import { createConnectTransport } from '@connectrpc/connect-web'
import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'

import { ward } from './client.js'
import { Page } from './page.js'
import './style.css'

/**
 * Binary rather than JSON: the page reads nothing it has to show as JSON,
 * and protobuf needs no registry to decode what a JSON transport would have to
 * be handed one for.
 */
const base = new URL('.', window.location.href).href.replace(/\/$/, '')
const transport = createConnectTransport({ baseUrl: base, useBinaryFormat: true })

createRoot(document.getElementById('root') as HTMLElement).render(
	<StrictMode>
		<Page ward={ward(transport)} />
	</StrictMode>,
)
