Skip template database cleanup during session teardown when the PostgreSQL server has already exited, so a refused connection no longer fails the test run.
