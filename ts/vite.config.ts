import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

/**
 * The page is built into ../dashboard/dist, which the Go package `dashboard`
 * embeds for a program to serve -- the ward exporter, beside Ward's API on the
 * same origin. It is built with relative paths so that it does not care where
 * it is mounted.
 *
 * `npm run dev` serves it on 5173 and sends the calls on to a Ward's http
 * listener (`http: {addr, allow_web: true}` in its configuration): WARD_HTTP,
 * http://localhost:14320 unless set. A call is a path beginning `/ward.` -- the
 * proto package -- so the page itself is never forwarded, and the listener
 * needs no `origins` for it.
 */
const ward = process.env['WARD_HTTP'] ?? 'http://localhost:14320'

export default defineConfig({
	plugins: [react()],
	base: './',
	build: {
		outDir: '../dashboard/dist',
		emptyOutDir: true,
	},
	server: {
		proxy: {
			'^/ward\\.': { target: ward, changeOrigin: true },
		},
	},
})
