# stream-schema-projection Specification

## Purpose

Defines how a connector maps columns of a mutating source onto its declared
`StreamSpec`, covering source columns that are added, dropped, renamed, or
retyped while a pipeline is running.

## Requirements

### Requirement: Projection is driven by the declared schema

A connector SHALL read exactly the columns declared by the stream's
`StreamSpec.schema` and emit exactly those columns. Source columns that are
not declared MUST NOT appear in the output, whether or not they exist in the
source.

#### Scenario: Source gains a column

- **WHEN** a new column is added to the source after the stream schema is declared
- **THEN** extraction succeeds and the emitted stream schema is unchanged

#### Scenario: Declared subset of a wide source

- **WHEN** the source contains fields beyond those declared by the stream
- **THEN** only the declared columns are read and emitted

### Requirement: Declared columns absent from the source fail extraction

When a declared column does not exist in the source (dropped or renamed), the
connector SHALL raise an error identifying the stream and the missing column.
It MUST NOT emit substitute values (such as NULLs) or an empty result in place
of the missing column.

#### Scenario: Declared column dropped from source

- **WHEN** a column named in `StreamSpec.schema` is dropped from the source
- **THEN** extraction raises an error identifying the stream and that column

#### Scenario: Declared column renamed in source

- **WHEN** a declared column is renamed in the source (old name gone, new name present)
- **THEN** extraction raises an error identifying the stream and the old column name

#### Scenario: Record-level sparsity is not schema drift

- **WHEN** a declared nullable field is present in the source structure but absent from some individual records
- **THEN** extraction succeeds and those records emit NULL for that field

#### Scenario: No silent substitution

- **WHEN** extraction fails because a declared column is absent
- **THEN** no batches containing NULL-filled or defaulted values for that column are emitted

### Requirement: Incompatible value types fail rather than change output types

When source values for a declared column cannot be represented in the
declared Arrow type, the connector SHALL raise an error instead of emitting
batches whose column types differ from `StreamSpec.schema`.

#### Scenario: Column type changed to incompatible values

- **WHEN** a declared `int64` column now contains non-numeric text
- **THEN** extraction raises an error instead of emitting a batch with a different type

#### Scenario: Compatible values are emitted with declared types

- **WHEN** source values are representable in the declared Arrow types
- **THEN** every emitted batch satisfies `batch.schema.equals(spec.schema, check_metadata=False)`
