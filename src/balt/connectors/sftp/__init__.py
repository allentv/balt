"""Sftp source connector: public imports for the ``sftp`` package.

The implementation lives in ``connector.py``; this package initializer only
re-exports the public names, so paramiko still loads lazily on first extract
and core stays pyarrow-only. Streams are caller-declared bindings of
arbitrary server datasets, so — unlike fixed-source connectors — there is no
``schemas.py``; the schema arrives with each caller's ``StreamSpec``.
"""

from balt.connectors.sftp.connector import SftpConnector, SftpStream

__all__ = ["SftpConnector", "SftpStream"]
