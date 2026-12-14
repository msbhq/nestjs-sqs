# Contributing

## Setup

Requirements: Node.js 22.12 or later (`.nvmrc` pins 26), npm, and Docker for the integration tests.

```sh
npm ci --ignore-scripts
```

`.npmrc` sets `ignore-scripts=true` and `save-exact=true`: no install script runs, and new
dependencies are pinned. The package has **zero runtime dependencies**; discuss any new
dev dependency in an issue first.

## Checks

| Command                    | What it does                                                                                                                                                                          |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `npm run lint`             | Biome lint and format check (`npm run lint:fix` to fix)                                                                                                                               |
| `npm run typecheck`        | `tsc --noEmit` on sources and tests                                                                                                                                                   |
| `npm test`                 | Unit tests (Vitest)                                                                                                                                                                   |
| `npm run build`            | ESM build in `dist/esm`, CommonJS build in `dist/cjs`                                                                                                                                 |
| `npm run test:fixtures`    | Builds, packs, installs the tarball in a CommonJS and an ES module project, compiles them with `tsc` and runs them; checks that every `exports` subpath has its `typesVersions` entry |
| `npm run test:integration` | Integration tests against ElasticMQ: run `docker compose up -d --wait` first                                                                                                          |

CI runs them on Node 22, 24 and 26, with Nest 11 and 12.

## Code rules

- `src/core` has no `@nestjs/*` import (enforced by Biome). Nest code lives in `src/nest`.
- Every constructor parameter uses an explicit `@Inject(...)`: the library never relies on
  `emitDecoratorMetadata`, so it works with any compiler and Vitest needs no SWC.
- `src/index.ts` and `src/testing/index.ts` are the only public entry points. Every exported
  symbol has a short JSDoc.
- Add a line to `CHANGELOG.md` under `Unreleased` for each user-visible change.

## Release

Releases are published by `.github/workflows/release.yml` with npm
[trusted publishing](https://docs.npmjs.com/trusted-publishers) (OIDC, with provenance; no npm token).

1. Move the `Unreleased` entries of `CHANGELOG.md` to a new version section and commit.
2. `npm version <major|minor|patch>`: updates `package.json` and `package-lock.json`, commits, and creates the tag `vX.Y.Z`.
3. `git push --follow-tags`.
4. The release workflow runs two jobs. `build`, with read-only rights, checks that the tag
   matches `package.json`, runs the checks, builds and packs the tarball. `publish` waits in the
   `npm-publish` environment; once a maintainer approves it in the Actions tab, it publishes that
   tarball. Only `publish` can get an OIDC token, and it runs no project code.

### One-time repository setup

- GitHub → Settings → Environments → `npm-publish`: add required reviewers, prevent
  self-review, and allow deployments from tags `v*` only.
- npmjs.com → package settings → Trusted publishing: GitHub Actions, organization `msbhq`,
  repository `nestjs-sqs`, workflow `release.yml`, environment `npm-publish`.
- GitHub → Settings → Code security: enable private vulnerability reporting and Dependabot alerts.
