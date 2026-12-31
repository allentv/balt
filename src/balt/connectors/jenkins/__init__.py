"""Jenkins source connector: public imports for the ``jenkins`` package.

The implementation lives in ``connector.py`` and the fixed stream
declarations in ``schemas.py``; this initializer only re-exports the public
names, keeping import overhead and surface area small. Error and transport
types stay importable from ``connector.py``, as in the buildkite package.
"""

from balt.connectors.jenkins.connector import (
    JenkinsConnector,
    JenkinsSettings,
    JenkinsStream,
)
from balt.connectors.jenkins.schemas import BUILDS_SCHEMA, BUILDS_SPEC

__all__ = [
    "BUILDS_SCHEMA",
    "BUILDS_SPEC",
    "JenkinsConnector",
    "JenkinsSettings",
    "JenkinsStream",
]
