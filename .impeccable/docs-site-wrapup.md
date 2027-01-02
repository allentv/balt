# balt docs site — wrap-up state (2026-12-31, session closed)

Pick-up file for the docs-site critique fix pass. Repo: `/home/allen/workspace/github/balt`, branch `main`, tree clean, **everything pushed**. Read this BEFORE any docs-site work (project memory links here).

## Status: fix pass COMPLETE and deployed — P3 backlog cleared (2027-01-02)

- **Site live**: https://allentv.github.io/balt/ — last deploy run [52964438551](https://github.com/allentv/balt/actions/runs/52964438551) **success** (push the P3 commit to re-deploy).
- **Critique**: finish review done (dual-agent, **32/40**, 24 findings), snapshot at `.impeccable/critique/2026-12-31T12-03-06Z__index-md.md` — **closed** via `critique-storage close 'index.md' <file>` (arg form that works: target = frontmatter `target`, snapshot = bare filename).
- **P3 pass (2027-01-02)**: F10 nav label → "Spec" both rails · F13 ⚠️ dropped · F14 intro warning → `.stamp-wip`, README blockquote → 2px oxblood stamp border · F15 `h1 + * > h2:first-child` drops the double rule · F16 outline labels wrap · F17 muted-token comment fixed · F19 orphan reworded ("runnable pipelines") · F20 `.vp-doc p { max-width: 75ch }` · F23 **accepted** (both 3px hits are the mandated active-tab `translateX(3px)` signature) · F24 `gradient-text` absent from bundle (cleared by VitePress 2.0 upgrade).

## Session commit ledger (all on origin/main)

| SHA | What |
|---|---|
| `4635b33…`–`07e58e7` | original site scaffold/content/root-docs/CI/skills series (6 commits) |
| `76d12cf` | CI fix: `Link root node_modules` workflow step (repo-root pages need the root `node_modules -> website/node_modules` symlink to resolve `vue/server-renderer`; gitignored, so CI must recreate it) |
| `f54a20d` | F2+F3: SPEC list de-indent (0 `<pre>` traps in built SPEC), version mentions → BALT 0.4 |
| `6618a13` | F6+F7 markup: generator emits `<table class="catalog">`, `<td data-label>`, `<code class="pkg">` (asserts hold 89/156/25/64) |
| `5e5cfe9` | F1/F4/F5/F6-CSS/F8/F9/F11/F12/F18/F21/F22: theme stamp on every page, mono tables, ink tab labels, ≤768px catalog cards, lobby card + corner stamp, in-voice 404, rail→meta row, numbered margin steps, shiki contrast (25→0 low-contrast), Inter removed, sidebar align 0 |
| `7202bc5` | brief → BALT 0.4 + this file |

## Verification already run (do not redo)

- `mise run check` green: ruff all passed · pyrefly 0 errors (25 suppressed) · pytest **3419 passed, 13 deselected**.
- `pnpm build` exit 0 with dead-link checks on (`ignoreDeadLinks` absent — never add it).
- Detector (URL mode): `low-contrast 25→0`, `gray-on-color 28→0`, `overused-font 1→0`; accepted advisories remain: `cream-palette`, `em-dash`, `side-tab`, `straggler`, `hover-layout-shift` (stock VP skip-link), `tiny-text` (mermaid SVG).
- `measure align` on `.VPSidebarItem.level-0 > .item` → 0 (residual unscoped hits are only the mandated active-tab `translateX(3px)`).

## Remaining (optional / later)

1. ~~P3 backlog~~ **done 2027-01-02** — see the P3 pass line above; F23 recorded as the accepted active-tab signature. Advisory only: 187 em-dashes voice audit.
2. **Re-run `$impeccable critique`** on `index.md` for the trend line against the closed 32/40 snapshot (P3 count should drop from 12).
3. **Preview server**: `vitepress preview` on :4174 (`o2ctl services restart docs-preview`); restart it after any rebuild — preview caches the asset listing at startup, stale hashed CSS otherwise. Port :4173 belongs to ANOTHER project's preview (foundry) — do not touch.
4. **Depicted provocations from the critique worth answering someday**: no shareable row anchors in the catalog; no nav path to Fivetran/Airbyte comparison material.
