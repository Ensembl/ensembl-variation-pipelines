# Ensembl variation utilities

Install with `python -m pip install '.[test]'` from this directory. The clients
use the MySQL command line. Resource locators support current and legacy
Ensembl layouts. Set FTP_NFS_DIR and OLD_FTP_NFS_DIR for local mirrors.

Run `python -m pytest tests/variation_utils` against an **empty disposable**
MySQL server. Tests create two databases and leave them on that server.
Set VARIATION_TEST_INI to a copy of tests/variation_utils/data/db_config.ini
to select a different port. Dispose of the instance after the suite.
For offline compression tests use `python -m pytest tests/variation_utils/test_file_utils.py`.
