import { sveltekit } from '@sveltejs/kit/vite';
import tailwindcss from '@tailwindcss/vite';
import { defineConfig } from 'vite';

export default defineConfig({
	plugins: [tailwindcss(), sveltekit()],
	server: {
		// In dev the UI runs here and the API runs separately; proxy /api to it.
		proxy: {
			'/api': 'http://127.0.0.1:8420'
		}
	}
});
