# balt docs design system

Single source of truth for the documentation site's visual world. Site root: `website/`.

## World

balt's docs are the public reading room of a card catalog: 89 connectors filed as
retrievable cards with category tabs, not a dump of a codebase in the dark
developer-docs template. Manila card-stock frames the masthead and nav rail; the
reading column is an off-white card; hairline rules are the only elevation. The
reader arrives with a question, opens a drawer (category tab), pulls a card
(connector entry), and follows the stamped quickstart to a first load —
contributors find the workflow without leaving the building.

## Color tokens

| Token          | Hex       | Use                                          |
|----------------|-----------|----------------------------------------------|
| Manila frame   | `#EFE7D6` | Page ground, masthead, nav rail (theme-color) |
| Reading surface| `#FBF7EE` | Reading card, content surfaces                |
| Ink            | `#1E1A14` | Body text, headings, active nav               |
| Muted ink      | `#6B6154` | Secondary text, inactive nav (dimmed by rank) |
| Oxblood accent | `#8C2F26` | Links, active state, rubber stamps            |
| Hairline       | `#D8CDB6` | 1px borders and rules — the only elevation    |
| Tab manila     | `#E4D7BC` | File-folder tab dividers, table headers       |
| Code ground    | `#F4EDDD` | Inline code and code blocks                   |

Light theme only. Single elevation is the 1px hairline: no shadows, no gradients.

## Typography

| Role                    | Face            | Notes                                        |
|-------------------------|-----------------|----------------------------------------------|
| Body                    | Source Serif 4  | 17px / 1.65, measure 65–75ch                 |
| Headings                | IBM Plex Sans   | Weights 500 / 600                            |
| Labels, nav, tables, code | IBM Plex Mono | Page titles set at display scale (drawer label) |
| Tables                  | IBM Plex Mono   | Tabular numerals in all columns              |

Faces are loaded via Google Fonts in the `head` of `website/.vitepress/config.ts`.

## Signature elements

- File-folder tab dividers on sidebar groups; the active tab is pulled forward
  with `translateX(3px)`.
- Ruled catalog-card treatment for tables, callouts, the on-page TOC, and
  prev/next footer links.
- Rubber-stamp treatments: `stamp-wip` marks the pre-1.0 warning, and a stamp
  square anchors the navbar masthead.

## Rules of use

- Full borders only — never a one-sided bar standing in for a box.
- No emoji icons; hierarchy comes from type weight and hairlines.
- No kickers or eyebrows above headings.
- No gradient text.
- Examples and tutorials are complete, never truncated.
- Copy is evidence-first: exact files, numbers, and constraints; no marketing
  filler (README register).
- The pre-1.0 work-in-progress warning stays visible on every public surface.
- Every page links back to GitHub source and SPEC.md — no dead ends.

## Where it lives

- `website/.vitepress/theme/style.css` — implementation of tokens, type, tabs,
  and stamps.
- `index.md` — the lobby homepage (first viewport: masthead, honest paragraph,
  WIP stamp, three drawer actions).
- `website/.vitepress/config.ts` — nav, sidebars, local search, edit links,
  font `head`.
- `website/.vitepress/theme/index.ts` — theme entry; loads the default theme
  and `style.css`.

## Change process

A restyle changes `website/.vitepress/theme/style.css` and this file in the
same PR. The design world is recorded from the built site during the finish
review — never improvised per page.