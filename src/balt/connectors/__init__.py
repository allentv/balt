"""Source connectors for balt.

Each connector lives in its own folder — one package per source (e.g.
``postgres/``) — and is a structurally-typed ``balt.Connector``
implementation whose public names its package ``__init__`` exports; the
contract gate test discovers classes from anywhere under this package. Keep
this initializer import-free: drivers (psycopg, and any future source SDKs)
stay optional extras, and core stays pyarrow-only.
"""
