# Lakehouse on Azure Data Lake Storage Gen2

The pipeline and the dashboard can keep every lakehouse table (Bronze, Silver, Quarantine, Gold, Ops)
in an ADLS Gen2 container instead of `data/lakehouse/`. The code, layers and business logic are the
same; only the storage location changes. Landing files, CSV exports and the company registry stay local.

| What | Where it goes | How |
|------|---------------|-----|
| Fab pipeline tables | `abfss://<container>@<account>.dfs.core.windows.net/fab-lakehouse/<layer>/<table>` | `conf/azure.yml` (`base_path`) |
| Company workspace tables | `<FABLAKE_WORKSPACE_LAKE>/<company>/lakehouse/<layer>/<table>` | `FABLAKE_WORKSPACE_LAKE` env var |
| Dashboard reads | same locations, through `pyarrow.fs.AzureFileSystem` | `FABLAKE_CONF=conf/azure.yml` |

Spark uses the `hadoop-azure` (ABFS) connector, downloaded from Maven Central the first time a session
starts (about 20 s, then cached in `~/.ivy2`). Its version must match PySpark's bundled Hadoop (3.4.1
for Spark 4.0); override with `FABLAKE_HADOOP_AZURE=org.apache.hadoop:hadoop-azure:<version>`.

## 1. Create the storage (once, in the Azure portal or CLI)

1. Create a **Storage account** with **Hierarchical namespace enabled** (that makes it ADLS Gen2).
   Name: 3–24 lowercase letters/digits.
2. Create a **container**, e.g. `lakehouse`.
3. Choose one way to authenticate:
   * **Account key**: Storage account → Security + networking → Access keys.
   * **SAS token**: Shared access signature with *Read, Write, Delete, List, Add, Create* on the
     container (blob service, container + object resource types).
   * **Service principal** (recommended for teams): an app registration given the
     *Storage Blob Data Contributor* role on the storage account.

```bash
# CLI equivalent (after `az login`)
az storage account create -n <account> -g <resource-group> -l <region> --sku Standard_LRS --hns true
az storage container create --account-name <account> -n lakehouse --auth-mode login
```

## 2. Set environment variables (never commit them)

```bash
export AZURE_STORAGE_ACCOUNT=<account>
export AZURE_STORAGE_CONTAINER=lakehouse
# exactly one of:
export AZURE_STORAGE_ACCOUNT_KEY='<key>'
# export AZURE_STORAGE_SAS_TOKEN='sv=...&sig=...'
# export AZURE_CLIENT_ID=... AZURE_CLIENT_SECRET=... AZURE_TENANT_ID=...
```

If several are set, the account key wins, then the SAS token, then the service principal. Credentials are
only read from the environment; `.env` files are git-ignored if you keep them in one.

## 3. Run

```bash
export JAVA_HOME="$PWD/.tools/jdk-17.0.21.1+2/Contents/Home" PATH="$JAVA_HOME/bin:$PATH"
python -m fablake.generate --out data/landing          # synthetic landing files (local)
python -m fablake.pipeline --conf conf/azure.yml        # Bronze -> Silver -> Gold written to ADLS

# dashboard reading the ADLS lakehouse
FABLAKE_CONF=conf/azure.yml streamlit run app/streamlit_app.py --server.port 8501

# company workspaces: uploads processed into ADLS too
export FABLAKE_WORKSPACE_LAKE="abfss://lakehouse@${AZURE_STORAGE_ACCOUNT}.dfs.core.windows.net/companies"
```

Verify against your account with the live test (it writes to a random sub-folder and deletes it):

```bash
export FABLAKE_AZURE_TEST_URI="abfss://lakehouse@${AZURE_STORAGE_ACCOUNT}.dfs.core.windows.net/fablake-ci"
pytest tests/test_azure.py -k live
```

## Notes and limits

* A wrong account name or a firewall makes ABFS retry for several minutes before failing (Hadoop's
  default backoff). Check the name and network first if a run seems to hang at Bronze.
* Delta works the same way (`FABLAKE_FORMAT=delta`); Delta's own jars and hadoop-azure are loaded together.
* On **Azure Databricks**, use the existing notebooks / `databricks.yml` with Unity Catalog external
  locations instead; storage auth is then handled by the workspace, and this module does not apply it.
* Costs: storage and transactions are billed to your Azure subscription.
