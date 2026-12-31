# balt docs site — wrap-up state (2026-12-31 night session)

Pick-up file for finishing the docs-site critique fix pass. Repo: `/home/allen/workspace/github/balt`, branch `main`.

## Done this session (committed / live)

- **Site is LIVE**: https://allentv.github.io/balt/ — workflow `docs.yml` green (run 52961124831), Pages source = GitHub Actions enabled via API (`build_type=workflow`).
- **CI root cause fixed**: repo-root pages (`srcDir: '..'`) resolve `vue/server-renderer` via a root `node_modules -> website/node_modules` symlink that CI lacked → workflow step `Link root node_modules` added (`76d12cf`).
- **Critique (finish review) complete**: dual-agent, 32/40, 24 findings, snapshot at `.impeccable/critique/2026-12-31T12-03-06Z__index-md.md`. Scope decided: fix P0–P2 + contract builds (F8/F11/F12); **P3 nitpicks skipped for now** (F10, F14–F17, F19, F20, F23, F24 — listed in snapshot's All Findings table). Version decision: mentions bump to **0.4**.
- **Fix commits already in local history (pushed or pending push — check `git log origin/main..HEAD`)**:
  - `f54a20d` docs: SPEC list rendering + version 0.4 mentions (F2, F3)
  - `6618a13` fix(catalog): `<table class="catalog">`, `data-label` tds, `<code class="pkg">` (F6 markup, F7) — generator asserts hold 89/156/25/64
  - brief `BALT 0.2`→0.4 fixed in `.impeccable/surfaces/index.md` (was uncommitted; should be in the final batch)

## In flight at time of writing

- `agent://FixTheme` (sub-agent, ~88%, verification phase): edits in worktree across
  `website/.vitepress/theme/style.css`, `theme/index.ts`, `website/.vitepress/config.ts`,
  `index.md`, `docs/quickstart.md` — findings F1 (global pre-1.0 stamp via theme Layout),
  F4 (mono table cells), F5 (tab label contrast), F6-CSS (≤768px catalog cards),
  F8 (lobby card + corner stamp), F9 (`themeConfig.notFound` + 3px link), F11 (remove landing
  rail, contributor links in meta row), F12 (numbered margin steps), F18 (shiki contrast),
  F21 (Inter → IBM Plex), F22 (9px sidebar align). It was told to commit its 5 files, NOT push.

## Remaining steps (in order)

1. Collect `FixTheme` result (`agent://FixTheme`); if its commit is missing, commit the 5 files + `.impeccable/surfaces/index.md` (suggested: `fix(theme): card-catalog contract pieces and contrast fixes`).
2. Verify: `flock /tmp/balt-docs-build.lock -c 'cd website && pnpm build'` (dead-link checks must stay ON), then `/home/allen/.agents/skills/impeccable/scripts/impeccable detect --json 'website/.vitepress/dist'` — expect color findings cleared; `cream-palette`/`side-tab`/`em-dash` advisories are accepted by brief.
3. Gate: `mise run check` (must be green: ruff len 120, pyrefly, pytest ~3419 passed / 13 deselected last run).
4. `git push origin main` → watch `gh run list --workflow=docs.yml` → deploy must go green (the `Link root node_modules` step is what makes it pass).
5. Optional: re-run `$impeccable critique` on `index.md` for the trend line (snapshot open — `$impeccable polish` closes it).
6. Preview server: `vitepress preview` orphan pid **1080132** on :4174 still running — kill when done (`kill 1080132`). Note :4173 is held by ANOTHER project's preview (foundry) — not ours, don't touch.

## Contract bits (if resuming mid-slice)

- Catalog markup contract (generator → CSS): `<table class="catalog">`, every `<td data-label="…">`, Extra cell `<code class="pkg">…</code>`; CSS scopes to `table.catalog` only.
- VitePress skill added: `.agents/skills/vitepress/SKILL.md` (Apache-2.0, TerminalSkills, targets 1.6) alongside `.agents/skills/docs-site/`.
- Build verification is flock-serialized: `flock /tmp/balt-docs-build.lock -c 'cd website && pnpm build'`.

## P3 backlog (skipped by user decision, for a later pass)

F10 label unify (Spec/Specification) · F14 converge 3 warning treatments · F15 empty double-rule band · F16 outline label wrap · F17 `--balt-muted` floor comment · F19 "Temporal." straggler · F20 SPEC 86–88ch measure · F23 3px align · F24 locate `gradient-text` in bundle · plus advisory: 187 em-dashes voice audit.
