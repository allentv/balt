# Changelog — Jira connector

Notable changes to `balt.connectors.jira`, newest first.

## [Unreleased]

### Added

- Initial release: `JiraConnector` extracting the window-bounded `issues`
  stream from Jira Cloud's enhanced JQL search endpoint
  `GET /rest/api/3/search/jql` (Basic auth over `BALT_JIRA_BASE_URL`,
  `BALT_JIRA_EMAIL`, `BALT_JIRA_API_TOKEN`, `nextPageToken` pagination,
  spec-driven projection). Standard connector layout introduced by this
  change: `__init__.py` (public re-exports), `schemas.py` (fixed
  `StreamSpec`s), `connector.py` (implementation), `README.md`, and this
  `CHANGELOG.md`.
