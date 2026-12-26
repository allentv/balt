# Changelog — GitHub connector

Notable changes to `balt.connectors.github`, newest first.

## [Unreleased]

### Added

- Initial revision: `GitHubConnector` with the `issues` stream from
  `GET https://api.github.com/repos/{owner}/{repo}/issues` (half-open
  `updated_at` windowing, `Link` pagination with an early stop at the window
  end, pull request exclusion), the standard connector layout
  (`__init__.py` re-exports, `schemas.py`, `connector.py`, `README.md`,
  `CHANGELOG.md`), configuration via `BALT_GITHUB_TOKEN`/
  `BALT_GITHUB_REPOSITORY`, and a stdlib HTTP transport behind an injectable
  `transport=` seam.
