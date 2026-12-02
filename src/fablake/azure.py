"""Azure Data Lake Storage Gen2 support: keep the lakehouse tables in ``abfss://`` paths.

Point ``base_path`` (pipeline config) or ``FABLAKE_WORKSPACE_LAKE`` (company workspaces) at::

    abfss://<container>@<account>.dfs.core.windows.net/<optional/prefix>

and provide **one** of these credentials through environment variables (never in config or Git):

=================  ==============================================================================
Account key        ``AZURE_STORAGE_ACCOUNT_KEY``
SAS token          ``AZURE_STORAGE_SAS_TOKEN`` (needs read/write/delete/list on the container)
Service principal  ``AZURE_CLIENT_ID`` + ``AZURE_CLIENT_SECRET`` + ``AZURE_TENANT_ID``
=================  ==============================================================================

Spark reaches ADLS through the ``hadoop-azure`` (ABFS) connector, downloaded from Maven Central
when the session starts; its version must match the Hadoop bundled with PySpark (3.4.1 for
Spark 4.0). The dashboard reads Gold / Ops tables through ``pyarrow.fs.AzureFileSystem``.
On Databricks, storage access is configured by the workspace (Unity Catalog / cluster config), so
nothing here is applied there.
"""

from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass

log = logging.getLogger(__name__)

HADOOP_AZURE = os.environ.get("FABLAKE_HADOOP_AZURE", "org.apache.hadoop:hadoop-azure:3.4.1")
_ABFSS = re.compile(r"^abfss?://(?P<container>[a-z0-9](?:[a-z0-9-]{1,61}[a-z0-9])?)@"
                    r"(?P<account>[a-z0-9]{3,24})\.dfs\.core\.windows\.net(?P<path>/.*)?$")


class AzureConfigError(ValueError):
    """Raised for a malformed abfss:// URI or missing credentials (the message never contains secrets)."""


@dataclass(frozen=True)
class AbfssPath:
    container: str
    account: str
    path: str  # without leading slash, may be ""

    @property
    def host(self) -> str:
        return f"{self.account}.dfs.core.windows.net"

    @property
    def arrow_path(self) -> str:
        """The same location as pyarrow's AzureFileSystem sees it (account = root)."""
        return f"{self.container}/{self.path}".rstrip("/")


def is_azure(uri) -> bool:
    return isinstance(uri, str) and uri.startswith(("abfss://", "abfs://"))


def parse(uri: str) -> AbfssPath:
    m = _ABFSS.match(uri.rstrip("/"))
    if not m:
        raise AzureConfigError(
            f"Not a valid ADLS Gen2 URI: {uri!r}. Expected abfss://<container>@<account>.dfs.core.windows.net/<path>")
    return AbfssPath(m["container"], m["account"], (m["path"] or "").strip("/"))


def join(uri: str, *parts: str) -> str:
    return "/".join([uri.rstrip("/"), *[p.strip("/") for p in parts]])


def credential_kind(env=None) -> str | None:
    env = os.environ if env is None else env
    if env.get("AZURE_STORAGE_ACCOUNT_KEY"):
        return "account_key"
    if env.get("AZURE_STORAGE_SAS_TOKEN"):
        return "sas"
    if all(env.get(k) for k in ("AZURE_CLIENT_ID", "AZURE_CLIENT_SECRET", "AZURE_TENANT_ID")):
        return "service_principal"
    return None


def hadoop_conf(p: AbfssPath, env=None) -> dict[str, str]:
    """Hadoop ABFS settings for one storage account, from environment credentials."""
    env = os.environ if env is None else env
    kind, h = credential_kind(env), p.host
    if kind == "account_key":
        return {f"fs.azure.account.key.{h}": env["AZURE_STORAGE_ACCOUNT_KEY"]}
    if kind == "sas":
        return {f"fs.azure.account.auth.type.{h}": "SAS",
                f"fs.azure.sas.token.provider.type.{h}":
                    "org.apache.hadoop.fs.azurebfs.sas.FixedSASTokenProvider",
                f"fs.azure.sas.fixed.token.{h}": env["AZURE_STORAGE_SAS_TOKEN"].lstrip("?")}
    if kind == "service_principal":
        return {f"fs.azure.account.auth.type.{h}": "OAuth",
                f"fs.azure.account.oauth.provider.type.{h}":
                    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
                f"fs.azure.account.oauth2.client.id.{h}": env["AZURE_CLIENT_ID"],
                f"fs.azure.account.oauth2.client.secret.{h}": env["AZURE_CLIENT_SECRET"],
                f"fs.azure.account.oauth2.client.endpoint.{h}":
                    f"https://login.microsoftonline.com/{env['AZURE_TENANT_ID']}/oauth2/token"}
    raise AzureConfigError(
        f"No Azure credentials for storage account '{p.account}'. Set AZURE_STORAGE_ACCOUNT_KEY, "
        "AZURE_STORAGE_SAS_TOKEN, or AZURE_CLIENT_ID + AZURE_CLIENT_SECRET + AZURE_TENANT_ID.")


def configure_spark(spark, *uris: str) -> None:
    """Register credentials for every storage account used by ``uris`` on the running session."""
    targets = {parse(u).account: parse(u) for u in uris if is_azure(u)}
    if not targets:
        return
    jsc = getattr(getattr(spark, "sparkContext", None), "_jsc", None)
    if jsc is None:  # Spark Connect / Databricks serverless: access is configured by the platform
        log.info("no JVM context; leaving ADLS authentication to the platform")
        return
    conf = jsc.hadoopConfiguration()
    for p in targets.values():
        for k, v in hadoop_conf(p).items():
            conf.set(k, v)
        log.info("ADLS Gen2 configured for account %s (%s)", p.account, credential_kind())


def arrow_fs(uri: str):
    """``(pyarrow filesystem, path)`` for a local folder or an abfss:// location."""
    from pyarrow import fs

    if not is_azure(uri):
        return fs.LocalFileSystem(), os.path.abspath(uri)
    p = parse(uri)
    env, kind = os.environ, credential_kind()
    kw = {}
    if kind == "account_key":
        kw["account_key"] = env["AZURE_STORAGE_ACCOUNT_KEY"]
    elif kind == "sas":
        kw["sas_token"] = env["AZURE_STORAGE_SAS_TOKEN"].lstrip("?")
    elif kind == "service_principal":
        kw.update(client_id=env["AZURE_CLIENT_ID"], client_secret=env["AZURE_CLIENT_SECRET"],
                  tenant_id=env["AZURE_TENANT_ID"])
    # no explicit credential: pyarrow falls back to DefaultAzureCredential (az login, managed identity)
    return fs.AzureFileSystem(p.account, **kw), p.arrow_path
