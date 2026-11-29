import { defineConfig } from 'vite';
import { readFileSync } from 'node:fs';

export default defineConfig({
  base: './',
  esbuild: { jsx: 'automatic' },
  plugins: [
    {
      name: 'bundled-dependency-notices',
      apply: 'build',
      generateBundle() {
        const packages = [
          'react',
          'react-dom',
          'scheduler',
          'lucide-react',
          '@fontsource-variable/inter',
          '@fontsource-variable/jetbrains-mono',
        ];
        const notices = packages.map((name) => {
          const dir = new URL('./node_modules/' + name + '/', import.meta.url);
          const { version } = JSON.parse(readFileSync(new URL('package.json', dir), 'utf8'));
          return name + ' ' + version + '\n\n' + readFileSync(new URL('LICENSE', dir), 'utf8');
        });
        this.emitFile({
          type: 'asset',
          fileName: 'assets/third-party-notices.txt',
          source: notices.join('\n\n'),
        });
      },
    },
  ],
});
