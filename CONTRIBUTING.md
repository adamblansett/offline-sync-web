# Contributing to `@adamblansett/offline-sync-web`

Thank you for your interest in contributing! This package is designed to remain lightweight, deterministic, SSR-safe, and strictly zero-dependency at runtime.

## Development Setup

- **Node.js**: `>= 20.0.0`
- Install dependencies:

```bash
npm install
```

## Verification Checks

Before opening a pull request, please make sure all checks pass:

```bash
npm run lint
npm run typecheck
npm run build
npm test
```

## Guidelines

1. **Zero runtime dependencies**: Keep `"dependencies": {}` in `package.json`. Framework integrations belong under `src/<framework>/` using optional `peerDependencies`.
2. **SSR safety**: Never assume `window`, `navigator`, `indexedDB`, or `BroadcastChannel` exist at module evaluation time.
3. **Deterministic tests**: Use injectable clocks (`now`), PRNGs (`random`), and `sleep` hooks in tests instead of flaky real-time timers.
4. **Type safety & lint**: Code must pass `tsc --noEmit` with `strict: true` and ESLint (`@typescript-eslint/no-explicit-any` is an error; use inline `type` imports).
5. **Tests & docs**: Add unit tests under `tests/` for new features or bug fixes and update `README.md` / `CHANGELOG.md` as appropriate.
