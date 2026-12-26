"""Source connectors for balt.

Each connector is a structurally-typed ``balt.Connector`` implementation in
its own module; the contract gate test discovers classes from anywhere under
this package. Keep this initializer import-free: drivers (psycopg, and any
future source SDKs) stay optional extras, and core stays pyarrow-only.
"""
