"""ADLS Gen2 support. Offline tests run everywhere; the live test needs a real storage account.

Live test (skipped unless configured)::

    export FABLAKE_AZURE_TEST_URI=abfss://<container>@<account>.dfs.core.windows.net/fablake-ci
    export AZURE_STORAGE_ACCOUNT_KEY=...   # or SAS / service principal, see fablake/azure.py
    pytest tests/test_azure.py -k live
"""

import os
import subprocess
import sys
import uuid

import pytest

from fablake import azure
from fablake.config import PipelineConfig
from fablake.workspace import Workspace

URI = "abfss://lake@fabacct.dfs.core.windows.net/fab-lakehouse"
CREDS = ("AZURE_STORAGE_ACCOUNT_KEY", "AZURE_STORAGE_SAS_TOKEN", "AZURE_CLIENT_ID", "AZURE_CLIENT_SECRET",
         "AZURE_TENANT_ID")


@pytest.fixture
def no_creds(monkeypatch):
    for k in CREDS:
        monkeypatch.delenv(k, raising=False)
    return monkeypatch


def test_parse_and_join():
    p = azure.parse(URI + "/")
    assert (p.container, p.account, p.path) == ("lake", "fabacct", "fab-lakehouse")
    assert p.host == "fabacct.dfs.core.windows.net" and p.arrow_path == "lake/fab-lakehouse"
    assert azure.parse("abfss://lake@fabacct.dfs.core.windows.net").arrow_path == "lake"
    assert azure.join(URI, "/gold/", "lot_summary") == URI + "/gold/lot_summary"
    assert azure.is_azure(URI) and not azure.is_azure("data/lakehouse") and not azure.is_azure(None)
    for bad in ["abfss://lake/x", "abfss://Lake@fabacct.dfs.core.windows.net", "s3://b/x",
                "abfss://lake@fab_acct.dfs.core.windows.net/x"]:
        with pytest.raises(azure.AzureConfigError):
            azure.parse(bad)


def test_hadoop_conf_per_credential_kind(no_creds):
    p = azure.parse(URI)
    h = "fabacct.dfs.core.windows.net"
    with pytest.raises(azure.AzureConfigError, match="No Azure credentials"):
        azure.hadoop_conf(p)

    assert azure.hadoop_conf(p, {"AZURE_STORAGE_ACCOUNT_KEY": "k1"}) == {f"fs.azure.account.key.{h}": "k1"}

    sas = azure.hadoop_conf(p, {"AZURE_STORAGE_SAS_TOKEN": "?sv=2024&sig=x"})
    assert sas[f"fs.azure.account.auth.type.{h}"] == "SAS"
    assert sas[f"fs.azure.sas.fixed.token.{h}"] == "sv=2024&sig=x"

    sp = azure.hadoop_conf(p, {"AZURE_CLIENT_ID": "id", "AZURE_CLIENT_SECRET": "s", "AZURE_TENANT_ID": "t"})
    assert sp[f"fs.azure.account.auth.type.{h}"] == "OAuth"
    assert sp[f"fs.azure.account.oauth2.client.endpoint.{h}"] == "https://login.microsoftonline.com/t/oauth2/token"
    # an incomplete service principal is not accepted
    assert azure.credential_kind({"AZURE_CLIENT_ID": "id", "AZURE_TENANT_ID": "t"}) is None


def test_configure_spark_sets_session_credentials(spark, no_creds):
    no_creds.setenv("AZURE_STORAGE_ACCOUNT_KEY", "test-key")
    azure.configure_spark(spark, URI, "data/landing")
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    assert conf.get("fs.azure.account.key.fabacct.dfs.core.windows.net") == "test-key"
    conf.unset("fs.azure.account.key.fabacct.dfs.core.windows.net")
    azure.configure_spark(spark, "data/lakehouse")  # local paths: nothing to do, no error


def test_config_placeholders(tmp_path, monkeypatch):
    f = tmp_path / "c.yml"
    f.write_text("base_path: abfss://${C}@${A}.dfs.core.windows.net/x\n")
    monkeypatch.delenv("C", raising=False)
    monkeypatch.setenv("A", "fabacct")
    with pytest.raises(ValueError, match="needs environment variable"):
        PipelineConfig.load(f)
    monkeypatch.setenv("C", "lake")
    assert PipelineConfig.load(f).base_path == "abfss://lake@fabacct.dfs.core.windows.net/x"
    assert PipelineConfig.load("conf/local.yml").base_path == "data/lakehouse"  # unchanged


def test_storage_ident_on_adls(spark, no_creds):
    from fablake.storage import Storage

    no_creds.setenv("AZURE_STORAGE_ACCOUNT_KEY", "k")
    st = Storage(spark, PipelineConfig(base_path=URI))
    assert st.ident("gold", "lot_summary") == URI + "/gold/lot_summary"
    spark.sparkContext._jsc.hadoopConfiguration().unset("fs.azure.account.key.fabacct.dfs.core.windows.net")
    no_creds.delenv("AZURE_STORAGE_ACCOUNT_KEY")
    with pytest.raises(azure.AzureConfigError):  # missing credentials fail before any Spark job
        Storage(spark, PipelineConfig(base_path=URI))


def test_workspace_lake_root(tmp_path, monkeypatch):
    local = Workspace(tmp_path)
    local.add_company("Acme")
    assert local.lakehouse_uri("acme") == str(tmp_path.resolve() / "acme" / "lakehouse")
    monkeypatch.setenv("FABLAKE_WORKSPACE_LAKE", "abfss://lake@fabacct.dfs.core.windows.net/companies/")
    remote = Workspace(tmp_path)
    assert remote.lakehouse_uri("acme") == "abfss://lake@fabacct.dfs.core.windows.net/companies/acme/lakehouse"
    with pytest.raises(azure.AzureConfigError):
        Workspace(tmp_path, lake_root="abfss://bad")


def test_arrow_fs_local(tmp_path):
    from pyarrow import fs

    f, p = azure.arrow_fs(str(tmp_path))
    assert isinstance(f, fs.LocalFileSystem) and p == str(tmp_path)


@pytest.mark.skipif(not (os.environ.get("FABLAKE_AZURE_TEST_URI") and azure.credential_kind()),
                    reason="set FABLAKE_AZURE_TEST_URI and Azure credentials to run against real ADLS Gen2")
def test_live_pipeline_on_adls(tmp_path):
    """End to end against a real storage account: generate -> Bronze/Silver/Gold in ADLS -> read back."""
    import pyarrow.parquet as pq
    from pyarrow import fs as pafs

    base = azure.join(os.environ["FABLAKE_AZURE_TEST_URI"], f"test-{uuid.uuid4().hex[:8]}")
    env = dict(os.environ, PYTHONPATH="src")
    subprocess.run([sys.executable, "-m", "fablake.generate", "--out", str(tmp_path / "landing"),
                    "--days", "4", "--lots-per-day", "4", "--wafers-per-lot", "5"], check=True, env=env)
    subprocess.run([sys.executable, "-m", "fablake.pipeline", "--conf", "conf/local.yml",
                    "--landing-path", str(tmp_path / "landing"), "--base-path", base,
                    "--export-csv-path", str(tmp_path / "exports")], check=True, env=env)
    f, root = azure.arrow_fs(base)
    try:
        assert pq.read_table(f"{root}/gold/lot_summary", filesystem=f).num_rows > 0
        runs = pq.read_table(f"{root}/ops/pipeline_runs", filesystem=f)
        assert runs.column("status").to_pylist() == ["SUCCEEDED"]
    finally:
        if f.get_file_info(root).type == pafs.FileType.Directory:
            f.delete_dir(root)
