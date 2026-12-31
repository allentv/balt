"""Employment Hero source connector: public imports for the ``employment_hero`` package.

The implementation lives in ``connector.py`` and the fixed stream declarations
in ``schemas.py``; this package initializer only re-exports the public names,
keeping import overhead and surface area small.
"""

from balt.connectors.employment_hero.connector import (
    EmploymentHeroAPIError,
    EmploymentHeroConnector,
    EmploymentHeroSettings,
    EmploymentHeroStream,
    Transport,
)
from balt.connectors.employment_hero.schemas import (
    EMPLOYEES_SCHEMA,
    EMPLOYEES_SPEC,
    LEAVE_REQUESTS_SCHEMA,
    LEAVE_REQUESTS_SPEC,
)

__all__ = [
    "EMPLOYEES_SCHEMA",
    "EMPLOYEES_SPEC",
    "LEAVE_REQUESTS_SCHEMA",
    "LEAVE_REQUESTS_SPEC",
    "EmploymentHeroAPIError",
    "EmploymentHeroConnector",
    "EmploymentHeroSettings",
    "EmploymentHeroStream",
    "Transport",
]
