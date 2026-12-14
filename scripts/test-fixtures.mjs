// Installs the packed tarball in a CommonJS and an ES module project, compiles them with tsc and runs them.
// Peers (@nestjs/*, @aws-sdk/client-sqs) and tsc resolve from the root node_modules.
import { execFileSync } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));
const tsc = join(root, 'node_modules', 'typescript', 'bin', 'tsc');
const run = (cmd, args, cwd) =>
  execFileSync(cmd, args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'] });

const packDir = mkdtempSync(join(tmpdir(), 'nestjs-sqs-pack-'));
try {
  const [{ filename }] = JSON.parse(
    run('npm', ['pack', '--json', '--ignore-scripts', '--pack-destination', packDir], root),
  );
  const tarball = join(packDir, filename);

  for (const [name, format, other] of [
    ['cjs', 'cjs', 'esm'],
    ['esm', 'esm', 'cjs'],
  ]) {
    const dir = join(root, 'test', 'fixtures', name);
    rmSync(join(dir, 'node_modules'), { recursive: true, force: true });
    run(
      'npm',
      [
        'install',
        tarball,
        '--no-save',
        '--no-package-lock',
        '--ignore-scripts',
        '--legacy-peer-deps',
      ],
      dir,
    );

    checkTypesVersions(join(dir, 'node_modules', '@msbhq', 'nestjs-sqs'));

    const files = run(process.execPath, [tsc, '-p', '.', '--listFiles'], dir);
    for (const entry of ['index.d.ts', 'testing/index.d.ts']) {
      if (!files.includes(`@msbhq/nestjs-sqs/dist/${format}/${entry}`)) {
        throw new Error(`${name}: tsc did not load dist/${format}/${entry}`);
      }
    }
    if (files.includes(`@msbhq/nestjs-sqs/dist/${other}/`)) {
      throw new Error(`${name}: tsc loaded dist/${other} types`);
    }

    process.stdout.write(run(process.execPath, ['index.js'], dir));
  }
} finally {
  rmSync(packDir, { recursive: true, force: true });
}

// TypeScript with moduleResolution node10 (the default of module commonjs) ignores `exports` and
// finds subpath types through `typesVersions` only. TypeScript 7 has no node10 to test it with.
function checkTypesVersions(packageDir) {
  const manifest = JSON.parse(readFileSync(join(packageDir, 'package.json'), 'utf8'));
  const typesVersions = manifest.typesVersions?.['*'] ?? {};
  for (const [subpath, target] of Object.entries(manifest.exports)) {
    const types = target?.require?.types;
    if (types === undefined) {
      continue;
    }
    const mapped = subpath === '.' ? [manifest.types] : typesVersions[subpath.slice(2)];
    if (mapped?.length !== 1 || mapped[0] !== types) {
      throw new Error(
        `typesVersions: ${subpath} must map to ${types}, got ${JSON.stringify(mapped)}`,
      );
    }
    if (!types.endsWith('.d.ts') || !existsSync(join(packageDir, types))) {
      throw new Error(`typesVersions: ${types} of ${subpath} is not in the package`);
    }
  }
}
