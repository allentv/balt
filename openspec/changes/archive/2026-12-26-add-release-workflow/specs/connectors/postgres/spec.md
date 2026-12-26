# Spec Delta

## MODIFIED Requirements

### Requirement: Driver and connection failures raise actionable errors

Using the connector without its optional dependency SHALL raise an error
naming `balt-etl[postgres]`. Connection and query failures during extraction
SHALL raise an error that preserves the underlying driver error for
diagnosis.

#### Scenario: Optional dependency missing

- **WHEN** the connector is used without the `postgres` extra installed
- **THEN** the raised error names `balt-etl[postgres]`

#### Scenario: Source unreachable

- **WHEN** extraction is attempted against a host that refuses connections
- **THEN** extraction raises an error that includes the original connection failure
