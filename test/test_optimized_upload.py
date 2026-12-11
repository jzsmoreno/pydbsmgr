import os
from datetime import datetime
from unittest.mock import Mock, patch

import numpy as np
import pandas as pd
import pyodbc
import pytest

from pydbsmgr.fast_upload import DataFrameToSQL, UploadToSQL

"""
Tests for the optimized DataFrame -> SQL Server upload helpers.

Most tests are pure unit tests (they mock `pyodbc.connect`), so they need no
database at all:

    pytest test/test_optimized_upload.py

The two `UploadToSQL.execute` tests (`test_execute_new_table` and
`test_execute_append`) open a real connection to check whether the target table
exists. They use the `mssql_connection_string` fixture, which **skips** them with
instructions when no SQL Server is reachable, and fails when
`PYDBSMGR_MSSQL_REQUIRED=1` is set (that is what CI does).

To run them locally, start the container with the same name the CI uses, so
debugging commands such as `docker logs test-container` never fail with
`Error response from daemon: No such container: test-container`:

    # 1. Build the image once (SQL Server 2022 is linux/amd64 only)
    docker build --platform linux/amd64 -t pydbsmgr-mssql .

    # 2. (Re)create the container - idempotent, no name conflicts
    docker rm -f test-container 2> /dev/null || true
    docker run -d \
        --platform linux/amd64 \
        --name test-container \
        -e ACCEPT_EULA=Y \
        -e MSSQL_PID=Developer \
        -e MSSQL_SA_PASSWORD=vSk60DcYRU \
        -p 1435:1433 \
        pydbsmgr-mssql

    # 3. Remove it when done (never fails if it is already gone)
    docker rm -f test-container

Notes:
- Ensure Docker is installed and running.
- On Apple Silicon / arm64 Linux the linux/amd64 image runs through emulation:
  enable "Use Rosetta for x86_64/amd64 emulation" in Docker Desktop, or register
  binfmt/QEMU (`docker run --privileged --rm tonistiigi/binfmt --install amd64`).
- Host, port, `sa` password and ODBC driver name are configurable through the
  PYDBSMGR_MSSQL_HOST, PYDBSMGR_MSSQL_PORT, MSSQL_SA_PASSWORD and
  PYDBSMGR_ODBC_DRIVER environment variables (useful on macOS where the ODBC
  driver may be installed under a different name, e.g. "{ODBC Driver 17 for SQL
  Server}").
"""

# Port 1435 on the host is mapped to 1433 inside the container (see Dockerfile).
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = "1435"
DEFAULT_PASSWORD = "vSk60DcYRU"
DEFAULT_DRIVER = "ODBC Driver 18 for SQL Server"


def build_connection_string() -> str:
    """Build the ODBC connection string used by the SQL Server test fixtures.

    Values are read from the environment so the same test suite can run against a
    container, a local SQL Server or a CI service without code changes.

    Returns
    -------
    `str`
        ODBC connection string pointing to the test SQL Server instance.
    """
    host = os.getenv("PYDBSMGR_MSSQL_HOST", DEFAULT_HOST)
    port = os.getenv("PYDBSMGR_MSSQL_PORT", DEFAULT_PORT)
    password = os.getenv("MSSQL_SA_PASSWORD", DEFAULT_PASSWORD)
    driver = os.getenv("PYDBSMGR_ODBC_DRIVER", DEFAULT_DRIVER)

    return (
        f"Driver={{{driver}}};"
        f"Server={host},{port};"
        "Database=master;"
        "UID=sa;"
        f"PWD={password};"
        "Encrypt=no;"
        "TrustServerCertificate=yes;"
    )


@pytest.fixture(scope="session")
def mssql_connection_string() -> str:
    """Return a connection string for a *reachable* SQL Server instance.

    The fixture is only used by tests that really talk to the database. When the
    server is unreachable the tests are skipped with setup instructions instead
    of failing with a driver error (a missing container used to surface as
    `Error response from daemon: No such container: test-container`). Set
    `PYDBSMGR_MSSQL_REQUIRED=1` (CI does that) to turn the skip into a failure.

    Returns
    -------
    `str`
        ODBC connection string of the verified SQL Server instance.
    """
    connection_string = build_connection_string()
    required = os.getenv("PYDBSMGR_MSSQL_REQUIRED", "0") == "1"

    try:
        connection = pyodbc.connect(connection_string, timeout=3, autocommit=True)
    except pyodbc.Error as error:
        message = (
            f"SQL Server is not reachable ({error}).\n"
            "Start the test container before running these tests:\n"
            "  docker build --platform linux/amd64 -t pydbsmgr-mssql .\n"
            "  docker rm -f test-container 2> /dev/null || true\n"
            "  docker run -d --platform linux/amd64 --name test-container \\\n"
            "    -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD=vSk60DcYRU \\\n"
            "    -p 1435:1433 pydbsmgr-mssql"
        )
        if required:
            pytest.fail(message)
        pytest.skip(message)

    connection.close()

    return connection_string


class TestDataFrameToSQL:

    @pytest.fixture
    def sample_df(self):
        return pd.DataFrame(
            {
                "id": [1, 2, 3],
                "name": ["Alice", "Bob", "Charlie"],
                "age": [25, 30, 35],
                "salary": [50000.0, 60000.0, 70000.0],
                "is_active": [True, False, True],
                "join_date": pd.to_datetime(["2020-01-01", "2020-02-01", "2020-03-01"]),
            }
        )

    @pytest.fixture
    def mock_connection_string(self):
        return build_connection_string()

    # -------------------------
    # Preprocess tests
    # -------------------------
    def test_preprocess_dataframe_edge_cases(self, sample_df, mock_connection_string):
        uploader = DataFrameToSQL(mock_connection_string)

        df = sample_df.copy()
        df.loc[0, "name"] = ""
        df.loc[1, "name"] = "NULL"
        df.loc[2, "name"] = "nan"

        processed = uploader._preprocess_dataframe(df)

        assert processed["name"].isnull().all()

    def test_preprocess_inf_nan(self, sample_df, mock_connection_string):
        uploader = DataFrameToSQL(mock_connection_string)

        df = sample_df.copy()
        df.loc[0, "salary"] = np.nan
        df.loc[1, "salary"] = np.inf
        df.loc[2, "salary"] = -np.inf

        processed = uploader._preprocess_dataframe(df)

        assert pd.isna(processed["salary"].iloc[0])
        assert pd.isna(processed["salary"].iloc[1])
        assert pd.isna(processed["salary"].iloc[2])

    # -------------------------
    # Schema inference
    # -------------------------
    def test_infer_schema_types(self, sample_df, mock_connection_string):
        uploader = DataFrameToSQL(mock_connection_string)

        assert uploader._infer_schema("id", sample_df, 512, True) in ["INT", "BIGINT"]
        assert uploader._infer_schema("salary", sample_df, 512, True) in ["FLOAT", "INT", "BIGINT"]
        assert uploader._infer_schema("is_active", sample_df, 512, True) == "BIT"

        assert "VARCHAR" in uploader._infer_schema("name", sample_df, 512, True)
        assert "DATETIME2" in uploader._infer_schema("join_date", sample_df, 512, True)

    def test_infer_schema_all_nulls(self, mock_connection_string):
        uploader = DataFrameToSQL(mock_connection_string)

        df = pd.DataFrame({"col": [None, None, None]})
        schema = uploader._infer_schema("col", df, 512, True)

        assert isinstance(schema, str)

    # -------------------------
    # Identifier sanitization
    # -------------------------
    @pytest.mark.parametrize(
        "input_name,expected",
        [
            ("test_table", "test_table"),
            ("test'table", "testtable"),
            ("test;table", "testtable"),
            ("123table", "_123table"),
            ("my table", "mytable"),
        ],
    )
    def test_sanitize_identifier(self, mock_connection_string, input_name, expected):
        uploader = DataFrameToSQL(mock_connection_string)
        assert uploader._sanitize_identifier(input_name) == expected

    # -------------------------
    # Data preparation
    # -------------------------
    def test_prepare_data_types(self, sample_df, mock_connection_string):
        uploader = DataFrameToSQL(mock_connection_string)

        prepared = uploader._prepare_data_for_insertion(sample_df)

        assert len(prepared) == len(sample_df)

        # Check types
        assert isinstance(prepared[0][0], int)
        assert isinstance(prepared[0][3], float)
        assert isinstance(prepared[0][4], bool)
        assert isinstance(prepared[0][5], (datetime, type(None)))

    # -------------------------
    # Connection pooling
    # -------------------------
    @patch("pyodbc.connect")
    def test_connection_pool_reuse(self, mock_connect, mock_connection_string):
        mock_conn = Mock()
        mock_conn.closed = False
        mock_connect.return_value = mock_conn

        uploader = DataFrameToSQL(mock_connection_string)

        with uploader._get_connection():
            pass

        with uploader._get_connection():
            pass

        assert mock_connect.call_count == 1

    @patch("pyodbc.connect", side_effect=Exception("DB down"))
    def test_connection_failure(self, mock_connect, mock_connection_string):
        uploader = DataFrameToSQL(mock_connection_string)

        with pytest.raises(Exception):
            with uploader._get_connection():
                pass

    # -------------------------
    # SQL queries
    # -------------------------
    def test_create_table_query_structure(self, sample_df, mock_connection_string):
        uploader = DataFrameToSQL(mock_connection_string)

        query = uploader._create_table_query("test_table", sample_df, 512, True)

        assert query.strip().startswith("CREATE TABLE")
        assert "(" in query and ")" in query
        assert query.count(",") >= len(sample_df.columns) - 1

    def test_insert_query_structure(self, sample_df, mock_connection_string):
        uploader = DataFrameToSQL(mock_connection_string)

        query = uploader._insert_table_query("test_table", sample_df)

        assert query.startswith("INSERT INTO")
        assert "VALUES" in query
        assert "?" in query


class TestUploadToSQL:

    @pytest.fixture
    def sample_df(self):
        return pd.DataFrame(
            {
                "id": list(range(100)),
                "name": [f"Person_{i}" for i in range(100)],
                "value": [i * 10.5 for i in range(100)],
            }
        )

    @pytest.fixture
    def conn_str(self):
        return build_connection_string()

    # -------------------------
    # Chunk size
    # -------------------------
    @pytest.mark.parametrize(
        "size,expected",
        [
            (5000, 1),
            (50000, 4),
            (500000, 10),
            (2000000, 20),
        ],
    )
    def test_calculate_chunk_size(self, conn_str, size, expected):
        uploader = UploadToSQL(conn_str)
        assert uploader._calculate_optimal_chunk_size(size) == expected

    # -------------------------
    # Execute
    # -------------------------
    def test_execute_new_table(self, sample_df, mssql_connection_string):
        uploader = UploadToSQL(mssql_connection_string)

        with patch.object(uploader, "_table_exists", return_value=False):
            with patch.object(
                uploader, "import_table", return_value={"rows_inserted": 100}
            ) as mock_import:
                with patch.object(
                    uploader, "upload_table", return_value={"rows_inserted": 10}
                ) as mock_upload:
                    uploader.execute(
                        sample_df, "test_table", chunk_size=1, method="override", verbose=False
                    )

                    mock_import.assert_called_once()
                    assert mock_upload.call_count == 0  # No upload_table calls with chunk_size=1

    def test_execute_append(self, sample_df, mssql_connection_string):
        uploader = UploadToSQL(mssql_connection_string)

        with patch.object(uploader, "_table_exists", return_value=True):
            with patch.object(
                uploader, "upload_table", return_value={"rows_inserted": 50}
            ) as mock_upload:

                result = uploader.execute(
                    sample_df, "test_table", chunk_size=2, method="append", verbose=False
                )

        assert result["operation"] == "append"
        assert mock_upload.call_count == 2

    def test_execute_invalid_method(self, sample_df, conn_str):
        uploader = UploadToSQL(conn_str)

        with pytest.raises(ValueError):
            uploader.execute(sample_df, "test", method="invalid")

    def test_execute_empty_df(self, conn_str):
        uploader = UploadToSQL(conn_str)

        with pytest.raises(ValueError):
            uploader.execute(pd.DataFrame(), "test", method="override")


class TestIntegration:

    def test_large_dataframe_chunking(self):
        df = pd.DataFrame({"a": range(10000)})

        uploader = UploadToSQL("mock")

        chunk_size = uploader._calculate_optimal_chunk_size(len(df))
        chunks = np.array_split(df, chunk_size)

        assert len(chunks) == chunk_size
        assert sum(len(c) for c in chunks) == len(df)

    def test_data_integrity_after_split(self):
        df = pd.DataFrame({"a": range(1000)})

        uploader = UploadToSQL("mock")
        chunk_size = uploader._calculate_optimal_chunk_size(len(df))
        # Use pandas-native splitting to preserve DataFrame structure
        chunks = [df.iloc[i : i + chunk_size] for i in range(0, len(df), chunk_size)]

        reconstructed = pd.concat(chunks).sort_index()

        pd.testing.assert_frame_equal(df, reconstructed)
