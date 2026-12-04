CHANGELOG
=========

.. towncrier release notes start

pytest-postgresql 11.0.0 (2026-12-04)
=====================================

Breaking changes
----------------

- ``PostgreSQLExecutor.stop()`` arguments are renamed from ``sig`` and ``exp_sig`` to ``stop_signal`` and ``expected_returncode``, matching mirakuru. Callers passing them by keyword need the new names. (`#1467 <https://github.com/dbfixtures/pytest-postgresql/issues/1467>`__)


Features
--------

- Add ``create_strategy`` to the process and noproc factories, with matching CLI
  and ini options, to select PostgreSQL's default, ``wal_log``, ``file_copy``, or
  the operating-system ``clone`` method when client fixtures copy the template
  database. The default remains unchanged; cloning does not guarantee reflinks. (`#1260 <https://github.com/dbfixtures/pytest-postgresql/issues/1260>`__)


Miscellaneous
-------------

- Run the ty type checker alongside mypy in pre-commit (`#1467 <https://github.com/dbfixtures/pytest-postgresql/issues/1467>`__)
- Set dependabot's versioning-strategy explicitly to increase-if-necessary. (`#1481 <https://github.com/dbfixtures/pytest-postgresql/issues/1481>`__)
- Move the unsupported-version and version-check exception messages into classmethods on the exception classes. (`#1494 <https://github.com/dbfixtures/pytest-postgresql/issues/1494>`__)


pytest-postgresql 10.0.0 (2026-11-04)
=====================================

Breaking changes
----------------

- Require pytest>=8.4, the lowest version compatible with the ``async`` extra (pytest-asyncio>=1.4).


Features
--------

- Add support for Python 3.15, drop support for Python 3.10 (`#1440 <https://github.com/dbfixtures/pytest-postgresql/issues/1440>`__)


Miscellaneous
-------------

- Freeze all pre-commit hook revisions to commit SHAs. (`#1441 <https://github.com/dbfixtures/pytest-postgresql/issues/1441>`__)
- Enable UP and PYI ruff rulesets (`#1444 <https://github.com/dbfixtures/pytest-postgresql/issues/1444>`__)
- Run docker and async-extra-less tests as steps of the regular test jobs, split test workflows per OS (`#1476 <https://github.com/dbfixtures/pytest-postgresql/issues/1476>`__)


pytest-postgresql 9.1.1 (2026-10-04)
====================================

Miscellaneous
-------------

- Update actions with zizmor 1.30.0 and migrate to maintained actionlint fork (`#1443 <https://github.com/dbfixtures/pytest-postgresql/issues/1443>`__)
- Adjust shared-automerge permissions (`#1457 <https://github.com/dbfixtures/pytest-postgresql/issues/1457>`__)
- Bump psycopg-binary alongside psycopg and group both packages in Dependabot updates (`#1460 <https://github.com/dbfixtures/pytest-postgresql/issues/1460>`__)


pytest-postgresql 9.1.0 (2026-09-04)
====================================

Features
--------

- ``pg_ctl`` discovery now finds a Windows PostgreSQL install without ``--postgresql-exec``.
  The default executable path is empty on Windows, and discovery probes
  ``%ProgramFiles%\PostgreSQL\*\bin\pg_ctl.exe`` (newest version first) and ``PATH`` after
  ``pg_config --bindir``. (`#1399 <https://github.com/dbfixtures/pytest-postgresql/issues/1399>`__)


Miscellaneous
-------------

- Migrate tests to be based on `actions-reuse` new composite action `uv-pytest-coverage` (`#1424 <https://github.com/dbfixtures/pytest-postgresql/issues/1424>`__)


pytest-postgresql 9.0.0 (2026-08-28)
====================================

Breaking changes
----------------

- Load functions passed to proc/noproc fixtures have to accept new `autocommit` argument. (`#902 <https://github.com/dbfixtures/pytest-postgresql/issues/902>`__)
- `postgresql_noproc` has an additional parameter `load_autocommit` which is grouped together with `load` making
  positional arguments filled till `depends_on` incompatible. (`#902 <https://github.com/dbfixtures/pytest-postgresql/issues/902>`__)
- Arguments after `dbname` in `postgresql_noproc` are now keyword-only. Update callers that pass
  `options`, `load`, `load_autocommit` or `depends_on` positionally. (`#1387 <https://github.com/dbfixtures/pytest-postgresql/issues/1387>`__)
- Arguments after `dbname` in `postgresql_proc` are now keyword-only. Update callers that pass
  `options`, `startparams`, `unixsocketdir`, `postgres_options`, `load` or `load_autocommit` positionally. (`#1387 <https://github.com/dbfixtures/pytest-postgresql/issues/1387>`__)
- Arguments after `dbname` in `PostgreSQLExecutor`. Update callers that pass
  +`shell`, `timeout`, `sleep`, `user`, `password`,
  +`options`, or `postgres_options` positionally. (`#1387 <https://github.com/dbfixtures/pytest-postgresql/issues/1387>`__)


Deprecations
------------

- Deprecated the unused ``version`` argument of ``DatabaseJanitor`` and ``AsyncDatabaseJanitor``. (`#1393 <https://github.com/dbfixtures/pytest-postgresql/issues/1393>`__)


Features
--------

- The database used to create/drop test databases and read the server version is no longer hardcoded to
  ``postgres``. Set it with the ``postgresql_maintenance_dbname`` ini option, the
  ``--postgresql-maintenance-dbname`` command line option, or the ``maintenance_dbname`` argument of
  ``factories.postgresql_noproc`` and ``DatabaseJanitor``/``AsyncDatabaseJanitor``. Defaults to ``postgres``. (`#653 <https://github.com/dbfixtures/pytest-postgresql/issues/653>`__)
- Allow running the SQL loader connection with autocommit enabled, so ``.sql`` files containing statements that cannot run inside a transaction block (such as ``CREATE DATABASE``) can be loaded. This is configurable without a custom loader in three ways: the ``postgresql_load_autocommit`` ini option, the ``--postgresql-load-autocommit`` command line flag, or the ``load_autocommit`` argument of the ``postgresql_proc`` / ``postgresql_noproc`` factories (which also maps to an ``autocommit`` argument on ``DatabaseJanitor`` / ``AsyncDatabaseJanitor``). (`#902 <https://github.com/dbfixtures/pytest-postgresql/issues/902>`__)
- Added async PostgreSQL fixture support via ``postgresql_async`` factory and ``AsyncDatabaseJanitor``.
  Added optional ``async`` extra (``pip install pytest-postgresql[async]``) providing ``pytest-asyncio`` (>= 1.4) and ``aiofiles`` dependencies. (`#1235 <https://github.com/dbfixtures/pytest-postgresql/issues/1235>`__)


Bugfixes
--------

- ``pg_ctl`` discovery no longer hands back a path that does not exist. A client-only PostgreSQL
  install (Debian/Ubuntu's ``libpq-dev`` without the matching server package) makes
  ``pg_config --bindir`` point at a directory holding no ``pg_ctl``; that path used to be returned
  unchecked, and the failure only surfaced later as ``Could not found ...`` when the executor read the
  server version. The path is now verified up front, and the ``ExecutableMissingException`` names the
  locations that were checked along with the ways to fix it: install the server package, point at a
  ``pg_ctl`` with ``--postgresql-exec``, or use ``postgresql_noproc`` against a server you run yourself.

  A broken ``pg_config`` is reported the same way. Only ``FileNotFoundError`` used to be handled, so a
  non-executable or failing ``pg_config`` escaped as a raw ``PermissionError``/``CalledProcessError``. (`#1031 <https://github.com/dbfixtures/pytest-postgresql/issues/1031>`__)
- Fixed ``DeprecationWarning`` on Python 3.14 from deprecated asyncio event-loop policy usage on Windows; use pytest-asyncio loop factories instead. (`#1295 <https://github.com/dbfixtures/pytest-postgresql/issues/1295>`__)


Documentation
-------------

- Corrected the README's description of how ``pg_ctl`` is located — it listed the discovery steps in
  the wrong order — and spelled out that ``postgresql_proc`` needs a local PostgreSQL server, pointing
  at ``postgresql_noproc`` for dockerised or otherwise externally managed servers. (`#1031 <https://github.com/dbfixtures/pytest-postgresql/issues/1031>`__)


Miscellaneous
-------------

- Pin GitHub Actions to immutable commit SHAs (`#1331 <https://github.com/dbfixtures/pytest-postgresql/issues/1331>`__)
- Enabled Ruff's `FBT <https://docs.astral.sh/ruff/rules/#flake8-boolean-trap-fbt>`_ rules to detect boolean positional arguments. (`#1387 <https://github.com/dbfixtures/pytest-postgresql/issues/1387>`__)
- ``postgresql_proc`` now tears down through a fixture ``yield`` instead of ``request.addfinalizer``.
  Consuming it as a pytest fixture is unaffected. (`#1397 <https://github.com/dbfixtures/pytest-postgresql/issues/1397>`__)
- Enabled Ruff's `PT <https://docs.astral.sh/ruff/rules/#flake8-pytest-style-pt>`_ rules
  to keep pytest usage consistent across the plugin and its test suite. (`#1397 <https://github.com/dbfixtures/pytest-postgresql/issues/1397>`__)
- Gathered all executors under common executors package. (`#1402 <https://github.com/dbfixtures/pytest-postgresql/issues/1402>`__)
- Add release-schedule workflow replacing manual release workflow. (`#1410 <https://github.com/dbfixtures/pytest-postgresql/issues/1410>`__)
- Migrated the Automerge workflow to `fizyk/actions-reuse` version 5.5.0. (`#1411 <https://github.com/dbfixtures/pytest-postgresql/issues/1411>`__)
- Add actionlint to pre-commit (`#1414 <https://github.com/dbfixtures/pytest-postgresql/issues/1414>`__)
- Configure Dependabot to update pre-commit dependencies. (`#1415 <https://github.com/dbfixtures/pytest-postgresql/issues/1415>`__)
- Add Python 3.15 to CI
- Add pyproject-fmt to pre-commit tools.
- Add zizmor to pre-commit and harden GitHub Actions workflow permissions.
- Deduplicate DatabaseJanitor codebase after async introduction.
- Extended coderabbit configuration
- Migrate developer environment from pipenv to uv
- Scope the ``test_postgres_terminate_connection`` (and async) connection check
  to the test's own database via ``datname = current_database()``.

  So a transient, already-closed janitor connection on the ``postgres`` maintenance
  database no longer causes spurious timeouts on macOS CI.
- Set CodeRabbit review profile to assertive for stricter pull request reviews.
- Update automerge to new 5.x version and change app id to client id


pytest-postgresql 8.1.0 (2026-05-15)
====================================

Features
--------

- Add Windows support for ``PostgreSQLExecutor``, including platform-specific start/stop handling. (`#1182 <https://github.com/dbfixtures/pytest-postgresql/issues/1182>`__)


Documentation
-------------

- Make sure diagrams are using unified terminology.


Miscellaneus
------------

- Fix typos (`#1267 <https://github.com/dbfixtures/pytest-postgresql/issues/1267>`__)
- Add ``pytest-postgresql`` as an editable self-install in the Pipfile; remove the manual ``from pytest_postgresql.plugin import *`` import from ``tests/conftest.py`` and the ``makeconftest`` call in ``tests/test_postgres_options_plugin.py`` that re-registered the plugin and caused duplicate-plugin errors under editable install.
- Add coderabbitai configuration with instructions to keep an eye for newsfragments.
- Attempt to overcome random failure on CI on MacOS on xdist workers where test_executor_init_with_password is receiving
  `FATAL: the database system is starting up` error message from psycopg.

  That's the only test that doesn't have guards against attempting to start on the same port as other xdist worker.
- Fix codecov pipeline configuration.
- Fixes for diagram workflow.
- Improve reliability of Coverage reporting on CI
- Migrate package publishing step to trusted publishing.


pytest-postgresql 8.0.0 (2026-01-23)
====================================

Breaking changes
----------------

- Refactor ``DatabaseJanitor`` to use explicit template management. This includes a new ``as_template`` flag and making ``dbname`` a required parameter. (`#890 <https://github.com/dbfixtures/pytest-postgresql/issues/890>`__)
- Bump the minimum supported pytest version to 8.2.

  The previous minimum was about two years old, and older pytest versions
  can be flaky with fixture chaining that relies on `getfixturevalue` on
  Python 3.12-3.13 when used alongside xdist. (`#890 <https://github.com/dbfixtures/pytest-postgresql/issues/890>`__)
- Support only PostgreSQL version 14 and up. (`#1250 <https://github.com/dbfixtures/pytest-postgresql/issues/1250>`__)
- Dropped support for Python 3.9 as it has reached End of Life


Bugfixes
--------

- Fix issue where `--postgresql-drop-test-database` was applied in process fixture.

  It was already being read in client and noprocess fixtures. (`#1148 <https://github.com/dbfixtures/pytest-postgresql/issues/1148>`__)


Documentation
-------------

- Add a Mermaid sequence diagram to the documentation to illustrate fixture chaining and hierarchical cloning. (`#890 <https://github.com/dbfixtures/pytest-postgresql/issues/890>`__)
- Improve code examples by adding types (`#1233 <https://github.com/dbfixtures/pytest-postgresql/issues/1233>`__)
- Add plugins' architecture diagram and display it in project's README. (`#1244 <https://github.com/dbfixtures/pytest-postgresql/issues/1244>`__)
- Improved README.rst:
  - Added a "Quick Start" section with a simple example.
  - Clarified `psycopg` 3 requirement for the plugin vs. `psycopg` 2 support for the application.
  - Updated PostgreSQL versioning notes (>= 10).
  - Explained the binary discovery mechanism (`pg_config` vs. fallbacks).
  - Promoted `DatabaseJanitor` as an advanced API.
  - Fixed broken table layouts and corrected various typos.


Features
--------

- Add ``depends_on`` parameter to ``postgresql_noproc`` factory to allow hierarchical cloning and chaining of process fixtures. (`#890 <https://github.com/dbfixtures/pytest-postgresql/issues/890>`__)
- Convert Config kept in TypedDict into a dataclass (`#1225 <https://github.com/dbfixtures/pytest-postgresql/issues/1225>`__)
- Marked support for Python 3.14


Miscellaneus
------------

- `#1127 <https://github.com/dbfixtures/pytest-postgresql/issues/1127>`__, `#1218 <https://github.com/dbfixtures/pytest-postgresql/issues/1218>`__
- Add new release workflow, which will allow releasing new versions directly from GitHub.
- Drop PostgreSQL 13 and add PostgreSQL 18 to the CI
- Update github-actions for actions-reuse 4.x
- Updates to pre-commit

  Replaced black with ruff-format, Added https://github.com/fizyk/pyproject-validator,
  Moved mypy configuration into pyproject.toml, extended line length to 120 characters.


7.0.2 (2025-05-17)
==================

Bugfixes
--------

- Fix an issue where number of search counts has been hard-default set to 5 by command-line default and ini setting could not override it. (`#1115 <https://github.com/dbfixtures/pytest-postgresql/issues/1115>`__)
- Update minimum required pytest version to 7.2

  Additionally added test run of `pytest-postgresql` against oldest supported versions. (`#1131 <https://github.com/dbfixtures/pytest-postgresql/issues/1131>`__)


Miscellaneus
------------

- Different approach to oldest requirements file. Trying to get dependabot off of it.
- Test pipeline optimisations


7.0.1 (2025-03-19)
==================

Bugfixes
--------

- Close postgresql connection after loading sql files.

  Fixes possible `ResourceWarning`
- Fixed an issue, where defining load paths in ini/toml configuration would fail
  due to pytest's LocalPath not having an endswith method.


7.0.0 (2025-02-23)
==================

Breaking changes
----------------

- Drop support for load parameter from client fixtures. This can be easily replaced by creating intermediary fixture between test and client fixture. (`#1087 <https://github.com/dbfixtures/pytest-postgresql/issues/1087>`__)
- Stop supporting Python 3.8 as it already reached EOL


Bugfixes
--------

- Passing all environment variables to the initdb.

  This helps the cases where og_ctl is replaced by custom shell script
  making additional calls, and needs all the variables, that ie server process gets. (`#1076 <https://github.com/dbfixtures/pytest-postgresql/issues/1076>`__)


Features
--------

- If a test run ended in an error that prevented proper test cleanup,
  developer can now use `--postgresql-drop-test-database` command line flag,
  to delete database from noproc fixture at the start. (`#265 <https://github.com/dbfixtures/pytest-postgresql/issues/265>`__)
- DatabaseJanitor.cursor now accepts optional parameter dbname, which defaults to `postgres`

  This database name is used to make connection to and return a cursor. (`#265 <https://github.com/dbfixtures/pytest-postgresql/issues/265>`__)
- When running tests with xdist, pytest-postgresql now attempts to detect random ports
  selected by other nodes by writing down a .port file in session temporary directory.

  The number of tries it attempts to select unused port is configurable,
  and defaults to 0.

  In case pytest-postgresql won't be able to select unused port,
  PortForException is thrown with appropriate message. (`#872 <https://github.com/dbfixtures/pytest-postgresql/issues/872>`__)
- Mark Python 3.13 as supported.


Miscellaneus
------------

- `#707 <https://github.com/dbfixtures/pytest-postgresql/issues/707>`__, `#895 <https://github.com/dbfixtures/pytest-postgresql/issues/895>`__, `#1047 <https://github.com/dbfixtures/pytest-postgresql/issues/1047>`__, `#1048 <https://github.com/dbfixtures/pytest-postgresql/issues/1048>`__, `#1055 <https://github.com/dbfixtures/pytest-postgresql/issues/1055>`__, `#1061 <https://github.com/dbfixtures/pytest-postgresql/issues/1061>`__, `#1062 <https://github.com/dbfixtures/pytest-postgresql/issues/1062>`__, `#1063 <https://github.com/dbfixtures/pytest-postgresql/issues/1063>`__, `#1081 <https://github.com/dbfixtures/pytest-postgresql/issues/1081>`__
- Add PostgreSQL 17 to CI and drop 12
- Add [bot] suffix to the pre-commit actor.
- Adjust links after repository transfer
- Adjust workflows for actions-reuse 3.0.1
- Fix DatabaseJanitor documentation.
- In Python 3.13, usage of a positional argument for `maxsplit` has been
  formally deprecated.
  Update code to use keyword argument `maxsplit` instead of positional.
- Skip local hooks from ci
- Skip newsfragment checks for pre-commit actor.
- Update pre-commit configuration to use ruff instead of flake8/pydocstyle


6.1.1 (2024-09-05)
==================

Bugfixes
--------

- Set minimum version of `port-for` dependecy in pyproject.toml for client installations. (`#1015 <https://github.com/dbfixtures/pytest-postgresql/issues/1015>`__)


6.1.0 (2024-09-04)
==================

Features
--------

- add support for \\ character in pytest temporary path (`#982 <https://github.com/dbfixtures/pytest-postgresql/issues/982>`__)


Miscellaneus
------------

- Add test for `PR #965 <https://github.com/dbfixtures/pytest-postgresql/pull/965>`_
- refactors test_executor.py to enable Mac


6.0.1 (2024-08-14)
==================

Bugfixes
--------

- Fixed a long-standing bug, where calls to pg_ctl weren't getting `LC_*` and `LANG` envvars,
  which caused issues on some systems not recognizing --auth parameter. (`#343 <https://github.com/dbfixtures/pytest-postgresql/issues/343>`__)


Miscellaneus
------------

- `#945 <https://github.com/dbfixtures/pytest-postgresql/issues/945>`__


6.0.0 (2024-03-11)
==================

Breaking changes
----------------

- DatabaseJanitor class now accepts only keyword arguments. (`#899 <https://github.com/dbfixtures/pytest-postgresql/issues/899>`__)


Bugfixes
--------

- Fix the remaining `DepcrecationWarning` for `datetime.datetime.utcnow` on Python 3.12. (`#896 <https://github.com/dbfixtures/pytest-postgresql/issues/896>`__)


Deprecations
------------

- Deprecated load parameter on a client fixture.
  Developers are encouraged to either use the load function/parameter
  for process fixture, or create an intermediate fixture placed between client
  and tests themselves to fill in the data. (`#850 <https://github.com/dbfixtures/pytest-postgresql/issues/850>`__)


Features
--------

- Now all sql files used to initialise database for tests, has to be passed as pathlib.Path instance.

  This helps the DatabaseJanitor choose correct behaviour based on parameter. (`#638 <https://github.com/dbfixtures/pytest-postgresql/issues/638>`__)
- Have separate parameters for template database name and database name in DatabaseJanitor.
  It'll make it much clearer to understand the code and Janitor's behaviour. (`#672 <https://github.com/dbfixtures/pytest-postgresql/issues/672>`__)
- Template databases are now created with is_template flag turned on, and not by setting allow_connections to false.

  The allow_connections flag being set to false is used strictly right before we attempt to drop the database. (`#914 <https://github.com/dbfixtures/pytest-postgresql/issues/914>`__)


Miscellaneus
------------

- `#865 <https://github.com/dbfixtures/pytest-postgresql/issues/865>`__, `#882 <https://github.com/dbfixtures/pytest-postgresql/issues/882>`__, `#893 <https://github.com/dbfixtures/pytest-postgresql/issues/893>`__, `#900 <https://github.com/dbfixtures/pytest-postgresql/issues/900>`__


5.1.1 (2024-03-07)
==================

Miscellaneus
------------

- Add missing python 3.12 classifier to pythin package. (`#915 <https://github.com/dbfixtures/pytest-postgresql/issues/915>`__)


5.1.0 (2024-01-29)
==================

Bugfixes
--------

- Update postgresql_load default value for it to fallback into the empty list (`#881 <https://github.com/dbfixtures/pytest-postgresql/issues/881>`__)


Features
--------

- Support for Python 3.12 (`#835 <https://github.com/dbfixtures/pytest-postgresql/issues/835>`__)


Miscellaneus
------------

- Removed misleading parapgraph from one example in a README (`#688 <https://github.com/dbfixtures/pytest-postgresql/issues/688>`__)
- Fixed typing exceptions for mypy 1.4 (`#765 <https://github.com/dbfixtures/pytest-postgresql/issues/765>`__)
- README: fix section markup (`#771 <https://github.com/dbfixtures/pytest-postgresql/issues/771>`__, `#776 <https://github.com/dbfixtures/pytest-postgresql/issues/776>`__)
- Add SQLAlchemy example for initialising common database state. (`#797 <https://github.com/dbfixtures/pytest-postgresql/issues/797>`__)
- Rely on cached/artifacted Pipfile.lock.
  That way, it will be specifically defined for given python version/system. (`#834 <https://github.com/dbfixtures/pytest-postgresql/issues/834>`__)
- CI Change - Add PostgreSQL 16, drop PostgreSQL 11 (`#836 <https://github.com/dbfixtures/pytest-postgresql/issues/836>`__)
- Replace usage of `pkg_resources.parse_version` with `packaging.version.parse` (`#858 <https://github.com/dbfixtures/pytest-postgresql/issues/858>`__)


5.0.0 (2023-05-20)
==================

Breaking changes
----------------

- Drop support for Python 3.7 (`#706 <https://github.com/dbfixtures/pytest-postgresql/issues/706>`__)
- psycopg is now a mandatory requirement.
  With pyscop2 it was optional due to the different ways it could be installed:

  * psycopg2 - that built itself
  * psycopg2-binary - binary distribution
  * psycopg2cffi - pypy enabled version

  Since psycopg version 3 there's only one package to install. (`#744 <https://github.com/dbfixtures/pytest-postgresql/issues/744>`__)
- Dropped --postgresql-logsprefix/postgresql_logsprefix options. All fixture data is already distinguished by tmpdir itself. (`#748 <https://github.com/dbfixtures/pytest-postgresql/issues/748>`__)


Features
--------

- Re-rise FileNotFound errors with more meaningful messages. (`#598 <https://github.com/dbfixtures/pytest-postgresql/issues/598>`__)
- Support Python 3.11 (`#678 <https://github.com/dbfixtures/pytest-postgresql/issues/678>`__)


Miscellaneus
------------

- Drop PyPy from CI (`#669 <https://github.com/dbfixtures/pytest-postgresql/issues/669>`__)
- pytest-postgresql will now recognise and use development postgresql versions (`#691 <https://github.com/dbfixtures/pytest-postgresql/issues/691>`__)
- Use towncrier to maintain project's newsfragments/changelog (`#700 <https://github.com/dbfixtures/pytest-postgresql/issues/700>`__)
- Move project dependency management to pipenv (`#701 <https://github.com/dbfixtures/pytest-postgresql/issues/701>`__)
- Migrate to shared automerge workflow for automatic tests dependency updates (`#702 <https://github.com/dbfixtures/pytest-postgresql/issues/702>`__)
- Use tbump instead of bumpversion to manage versioning and releases. (`#703 <https://github.com/dbfixtures/pytest-postgresql/issues/703>`__)
- Move most of package configuration to pyproject.toml (`#704 <https://github.com/dbfixtures/pytest-postgresql/issues/704>`__)
- Introduce Typed config dict (`#706 <https://github.com/dbfixtures/pytest-postgresql/issues/706>`__)
- Use ankane/setup-postgres@v1 to setup postgresql in CI instead of custom scripts. (`#708 <https://github.com/dbfixtures/pytest-postgresql/issues/708>`__)
- Pass codecov_token to codecov action to upload coverage. (`#721 <https://github.com/dbfixtures/pytest-postgresql/issues/721>`__)
- Replaced flake8 and pydocstyle with ruff, turned on isort rules (`#735 <https://github.com/dbfixtures/pytest-postgresql/issues/735>`__)
- Split single bid test job into smaller running each after another. (`#740 <https://github.com/dbfixtures/pytest-postgresql/issues/740>`__)


4.1.1
=====

Misc
----

- Error message typo fix
- Docker documentation example typo fixes
- Have setuptools required as package dependency. pkg_resources.parse_version is used in code
  but setuptools was only used as build requirements

4.1.0
=====

Features
--------

- Import FixtureRequest from pytest, not private _pytest.
  Require at least pytest 6.2
- Replace tmpdir_factory with tmp_path_factory

4.0.0
=====

Features
--------

- Upgrade to psycopg 3.
- Xdist running test connecting to already existing postgresql,
  will now create separate databases for each worker.

Backward Incompatibilities
--------------------------

- Use psycopg 3 and return its connections in client fixtures.
- Drop support for postgresql 9.6
- client fixture will no longer utilize configuration's load param
- client fixture will no longer utilize configuration's dbanme parameter

Misc
----

- Add Postgresql 14 to the CI

3.1.2
=====

Bugfix
------

- Database can be created by DatabaseJanitor or the client fixture when an isolation
  level is specified.

3.1.1
=====

Misc
----

- rely on `get_port` functionality delivered by `port_for`

3.1.0
=====

Features
--------

- Added type annotations and compatibitlity with PEP 561

Misc
----

- pre-commit configuration

3.0.2
=====

Bugfix
------

- Changed `UPDATE pg_database SET` to `ALTER`. System tables should not be updated.

3.0.1
=====

Bugfix
------

- Fixed DatabaseJanitor port type hint to int from str
- Changed retry definition to not fail if psycopg2 is not installed.
  Now the default is Exception.

Misc
----

- Support python 3.7 and up

3.0.0
=====

Features
--------

- Ability to create template database once for the process fixture and
  re-recreate a clean database out of it every test. Not only it does provide some
  common db initialisation between tests but also can speed up tests significantly,
  especially if the initialisation has lots of operations to perform.
- DatabaseJanitor can now define a `connection_timeout` parameter.
  How long will it try to connect to database before raising a TimeoutError
- Updated supported python versions
- Unified temporary directory handling in fixture. Settled on tmpdir_factory.
- Fully moved to the Github Actions as CI/CD pipeline

Deprecations
------------

- Deprecated support for `logs_prefix` process fixture factory argument,
  `--postgresql-logsprefix` pytest command line option and `postgresql_logsprefix`
  ini configuration option. tmpdir_factory now builds pretty unique temporary directory structure.

Backward Incompatibilities
--------------------------

- Dropped support for postgresql 9.5 and down
- Removed init_postgresql_database and drop_postgresql_database functions.
  They were long deprecated and their role perfectly covered by DatabaseJanitor class.
- `pytest_postgresql.factories.get_config` was moved to `pytest_postgresql.config.get_config`
- all `db_name` keywords and attributes were renamed to `dbname`
- postgresql_nooproc fixture was renamed to postgresql_noproc

Bugfix
------

- Use `postgresql_logsprefix` and `--postgresql-logsprefix` again.
  They were stopped being used somewhere along the way.
- Sometimes pytest-postrgesql would fail to start postgresql with
  "FATAL:  the database system is starting up" message. It's not really a fatal error,
  but a message indicating that the process still starts. Now pytest-postgresql will wait properly in this cases.

2.6.1
=====

- [bugfix] To not fail loading code if no postgresql version is installed.
  Fallback for janitor and process fixture only, if called upon.

2.6.0
=====

- [enhancement] add ability to pass options to pg_ctl's -o flag to send arguments to the underlying postgres executable
  Use `postgres_options` as fixture argument, `--postgresql-postgres-options` as pytest starting option or
  `postgresql_postgres_options` as pytest.ini configuration option

2.5.3
=====

- [enhancement] Add ability to set up isolation level for fixture and janitor

2.5.2
=====

- [fix] Status checks for running postgres depend on pg_ctl status code,
  not on pg_ctl log language. Fixes starting on systems without C locale.
  Thanks @Martin Meyries.


2.5.1
=====

- [fix] Added LC_* env vars to running initdb and other utilities.
  Now all tools and server are using same, C locale


2.5.0
=====

- [feature] Ability to define default schema to initialize database with
- [docs] Added more examples to readme on how to use the plugin


2.4.1
=====

- [enhancement] extract NoopExecutor into it's own submodule
- [bugfix] Ignore occasional `ProcessFinishedWithError` error on executor exit.
- [bugfix] Fixed setting custom password for process fixture
- [bugfix] Fix version detection, to allow for two-digit minor version part

2.4.0
=====

- [feature] Drop support for python 3.5
- [enhancement] require at least mirakuru 2.3.0 (executor's stop method parameter's change)
- [bug] pass password to DatabaseJanitor in client's factory

2.3.0
=====

- [feature] Allow to set password for postgresql. Use it throughout the flow.
- [bugfix] Default Janitor's connections to postgres database. When using custom users,
  postgres attempts to use user's database and it might not exist.
- [bugfix] NoopExecutor connects to read version by context manager to properly handle cases
  where it can't connect to the server.

2.2.1
=====

- [bugfix] Fix drop_postgresql_database to actually use DatabaseJanitor.drop instead of an init

2.2.0
=====

- [feature] ability to properly connect to already existing postgresql server using ``postgresql_nooproc`` fixture.

2.1.0
=====

- [enhancement] Gather helper functions maintaining postgresql database in DatabaseJanitor class.
- [deprecate] Deprecate ``init_postgresql_database`` in favour of ``DatabaseJanitor.init``
- [deprecate] Deprecate ``drop_postgresql_database`` in favour of ``DatabaseJanitor.drop``

2.0.0
=====

- [feature] Drop support for python 2.7. From now on, only support python 3.5 and up
- [feature] Ability to configure database name through plugin options
- [enhancement] Use tmpdir_factory. Drop ``logsdir`` parameter
- [ehnancement] Support only Postgresql 9.0 and up
- [bugfix] Always start postgresql with LC_ALL, LC_TYPE and LANG set to C.UTF-8.
  It makes postgresql start in english.

1.4.1
=====

- [bugfix] Allow creating test database with hyphens

1.4.0
=====

- [enhancements] Ability to configure additional options for postgresql process and connection
- [bugfix] - removed hard dependency on ``psycopg2``, allowing any of its alternative packages, like
  ``psycopg2-binary``, to be used.
- [maintenance] Drop support for python 3.4 and use 3.7 instead

1.3.4
=====

- [bugfix] properly detect if executor running and clean after executor is being stopped

    .. note::

        Previously if a test failed, there was a possibility of the executor being removed when python was closing,
        causing it to print ignored errors on already unloaded modules.

1.3.3
=====

- [enhancement] use executor's context manager to start/stop postrgesql server in a fixture

1.3.2
=====

- [bugfix] version regexp to correctly catch postgresql 10

1.3.1
=====

- [enhancement] explicitly turn off logging_collector

1.3.0
=====

- [feature] pypy compatibility

1.2.0
=====

- [bugfix] - disallow connection to database before it gets dropped.

    .. note::

        Otherwise it caused random test subprocess to connect again and this the drop was unsuccessful which resulted in many more test fails on setup.

- [cleanup] - removed path.py dependency

1.1.1
=====

- [bugfix] - Fixing the default pg_ctl path creation

1.1.0
=====

- [feature] - migrate usage of getfuncargvalue to getfixturevalue. require at least pytest 3.0.0

1.0.0
=====

- create command line and pytest.ini configuration options for postgresql starting parameters
- create command line and pytest.ini configuration options for postgresql username
- make the port random by default
- create command line and pytest.ini configuration options for executable
- create command line and pytest.ini configuration options for host
- create command line and pytest.ini configuration options for port
- Extracted code from pytest-postgresql
