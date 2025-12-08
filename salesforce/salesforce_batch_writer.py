# salesforce_batch_writer.py
#
# PySpark Data Source to write to Salesforce via Bulk API (v1 or v2).
# Assumptions:
# - Relationship columns are pre-flattened (e.g., "Account.External_Id__c" or "Parent__r.External_Id__c")
# - Columns are scalar values (string/number/bool/date/time). No arrays/structs.
# - Datetime/date -> ISO strings; Decimal -> string.

from dataclasses import dataclass
from typing import Iterator, List, Dict, Any, Optional
import datetime
from decimal import Decimal

from pyspark.sql.datasource import DataSource, DataSourceWriter, WriterCommitMessage
from pyspark.sql.types import StructType
from pyspark.sql import Row
from pyspark import TaskContext

@dataclass
class SalesforceCommitMessage(WriterCommitMessage):
    """Partition-level write summary returned after a successful write.

    Args:
        partition_id: Spark partition identifier for the task.
        records_written: Number of records successfully written.
        errors: Number of errors encountered (should be zero on success).
    """
    partition_id: int
    records_written: int
    errors: int

class SalesforceBatchDataSource(DataSource):
    """
    A Salesforce batch datasource for PySpark to write to Salesforce sObjects via Bulk API (v1 or v2).

    This datasource enables writing batch data from Spark DataFrames to Salesforce using Bulk API 2.0 by default,
    with minimal support for Bulk API 1.0 inserts.

    Name
    ----
    `salesforce-batch`

    Notes
    -----
    - Requires the `simple-salesforce` library for Salesforce API integration.
    - Write-only datasource: supports DataFrame batch write operations (no read operations).
    - Relationship columns must be pre-flattened (e.g., "Account.Oracle_Id__c", "Parent__r.External_Id__c").
    - Columns must be scalar values only (string/number/bool/date/time); arrays/structs are not supported.
    - Datetime/date values are converted to ISO-8601 strings; Decimal is converted to string.
    - Null handling is controlled by `ignoreNullValues`:
      - "true": omit nulls (destination values remain unchanged)
      - "false" (default): clear fields using a CSV-safe null token

    Parameters
    ----------
    username : str
        Salesforce username (email address)

    password : str
        Salesforce password

    security_token : str
        Salesforce security token (from Salesforce Setup)

    sobject : str
        Target Salesforce sObject API name (e.g., "Contact", "Account", "Custom__c")

    instance_url : str, optional
        Custom Salesforce instance URL (auto-detected via domain fallback if not provided)

    domain : str, optional
        Salesforce domain: "login" (production) or "test" (sandbox). Default: "login"

    api_version : str, optional
        "2" for Bulk API 2.0 (default), "1" for limited Bulk API 1.0 support (insert only)

    operation : str, optional
        "insert" (default), "update", "upsert", or "delete"

    upsertField, externalIdField : str, optional
        External ID field for upsert. Required when operation="upsert".
        Ensure the field is configured as an External ID in Salesforce (or use your org’s external ID field).

    batchSize : str, optional
        Preferred batch size hint for Bulk API (default: "10000")

    ignoreNullValues : str, optional
        "true" to omit nulls; "false" to clear fields (default: "false")

    Examples
    --------
    Register the Salesforce datasource:

    >>> spark.dataSource.register(SalesforceBatchDataSource)

    Load Salesforce credentials via Databricks Secrets:

    >>> sf_creds = {}
    >>> SF_USERNAME = dbutils.secrets.get(scope="neil-salesforce", key="username")
    >>> SF_PASSWORD = dbutils.secrets.get(scope="neil-salesforce", key="password")
    >>> SF_TOKEN = dbutils.secrets.get(scope="neil-salesforce", key="token")
    >>> SF_DOMAIN = dbutils.secrets.get(scope="neil-salesforce", key="domain")  # "login" or "test"
    >>> try:
    ...     SF_INSTANCE_HOST = dbutils.secrets.get(scope="neil-salesforce", key="instance_host")
    ...     SF_INSTANCE_URL = f"https://{SF_INSTANCE_HOST}"
    ... except Exception:
    ...     # Fallback to Salesforce login endpoints based on domain
    ...     SF_INSTANCE_URL = "https://test.salesforce.com" if SF_DOMAIN == "test" else "https://login.salesforce.com"
    >>> sf_creds = {
    ...     "username": SF_USERNAME,
    ...     "password": SF_PASSWORD,
    ...     "security_token": SF_TOKEN,
    ...     "instance_url": SF_INSTANCE_URL,
    ...     "domain": SF_DOMAIN,
    ... }

    Prepare a DataFrame with flattened relationship column(s):

    >>> from pyspark.sql.functions import col
    >>> # contacts_df columns: FirstName, LastName, Email, AccountExtId
    >>> df_ready = contacts_df.select(
    ...     "FirstName",
    ...     "LastName",
    ...     "Email",  # Contact upsert key in this example
    ...     col("AccountExtId").alias("Account.Oracle_Id__c")  # Link Contact -> Account by Account external ID
    ... )

    Upsert to Salesforce (Bulk API 2.0):

    >>> (df_ready.write
    ...  .format("salesforce-batch")
    ...  .mode("append")
    ...  .options(**sf_creds)
    ...  .option("sobject", "Contact")
    ...  .option("api_version", "2")
    ...  .option("operation", "upsert")
    ...  .option("upsertField", "Email")   # child field to upsert on. unique key
    ...  # Optional tuning:
    ...  # .option("ignoreNullValues", "true")  # omit nulls instead of clearing
    ...  # .option("batchSize", "10000")
    ...  .save()
    ... )

    Linking via a custom lookup relationship (example):

    >>> df_ready = contacts_df.select(
    ...     "FirstName",
    ...     "LastName",
    ...     "Email",
    ...     col("ParentExtId").alias("Parent__r.External_Id__c")
    ... )

    Key Features
    ------------
    - Upsert key validation: fails early if the upsert key is missing/blank/null in any record.
    - Partition-aware commit summary with records written and error counts.
    - CSV-safe null token handling for Bulk API 2.0 when ignoreNullValues="false".
    """

    @classmethod
    def name(cls):
        """Return the registered name for this data source.

        Returns:
            str: The short name used to register the data source ("salesforce-batch").
        """
        return "salesforce-batch"

    def schema(self):
        """Schema is not required; writer consumes Row values directly.

        Returns:
            None: Schema is not used for this DataSource.
        """
        return None

    def writer(self, schema: StructType, overwrite: bool):
        """Create a DataSourceWriter for this DataSource.

        Args:
            schema: The Spark schema for the incoming DataFrame.
            overwrite: Whether the write mode requests overwrite (ignored).

        Returns:
            SalesforceBatchWriter: A writer configured with options and schema.
        """
        return SalesforceBatchWriter(self.options, schema)

class SalesforceBatchWriter(DataSourceWriter):
    """Batch writer for Salesforce Bulk API (v1 and v2).

    Handles insert/update/upsert/delete operations. Enforces flattened relationship
    fields and normalizes values to wire-safe scalar formats. Supports ADF-style
    null handling via the `ignoreNullValues` option, and validates upsert keys.
    """

    def __init__(self, options: Dict[str, str], schema: StructType):
        """Initialize the writer with options and schema.

        Args:
            options: Write options including credentials, sObject name, operation, etc.
            schema: The Spark schema for the incoming DataFrame.
        """
        self.options = options
        self.schema = schema

    # ---------- Minimal normalization ----------

    def _normalize_value(self, value: Any) -> Optional[Any]:
        """Normalize a single value to a scalar suitable for Salesforce payloads.

        Behavior:
        - None -> None (handled upstream in _prepare_record depending on ignoreNullValues)
        - datetime/date -> ISO-8601 string
        - Decimal -> string (to preserve precision)
        - list/dict -> None (requires pre-flattened relationships)
        - other scalar types -> returned as-is

        Args:
            value: The raw field value from the Spark Row.

        Returns:
            Optional[Any]: Normalized scalar, or None if the value should be omitted/treated as null.
        """
        if value is None:
            return None
        if isinstance(value, (datetime.datetime, datetime.date)):
            return value.isoformat()
        if isinstance(value, Decimal):
            return str(value)
        if isinstance(value, (list, dict)):
            # Enforce: user must pre-flatten relationship fields to columns
            return None
        return value

    def _prepare_record(self, row: Row) -> Dict[str, Any]:
        """
        Convert a Spark Row into a flat dict of normalized scalar values.

        Null handling:
        - ignoreNullValues=true: omit nulls (leave destination unchanged)
        - ignoreNullValues=false: encode nulls using CSV-safe token '#N/A' so Bulk API 2.0 clears fields

        Non-scalar values (list/dict) are dropped to enforce pre-flattened relationships.

        Args:
            row: A Spark Row with field values to send to Salesforce.

        Returns:
            Dict[str, Any]: A flat dictionary of field API names to normalized values.
        """
        row_dict = row.asDict(recursive=True)
        record: Dict[str, Any] = {}

        ignore_nulls = (self.options.get("ignoreNullValues") or "false").strip().lower() == "true"
        CSV_NULL_TOKEN = "#N/A"  # standard Bulk API CSV null marker

        for field_name, raw_value in row_dict.items():
            # Enforce pre-flattening: skip nested structures
            if isinstance(raw_value, (list, dict)):
                continue

            normalized = self._normalize_value(raw_value)

            if normalized is None:
                if ignore_nulls:
                    # Omit field entirely (destination remains unchanged)
                    continue
                else:
                    # Clear field using CSV-safe null token
                    record[field_name] = CSV_NULL_TOKEN
            else:
                record[field_name] = normalized

        return record

    # ---------- Bulk v2 with simple compatibility ----------

    def _bulk2_call(
        self,
        sf,
        sobject: str,
        operation: str,
        records: List[Dict[str, Any]],
        batch_size: int,
        upsert_key: Optional[str] = None,
    ):
        """Execute a Bulk API 2.0 job for the given operation and records.

        Uses the modern signature if available and falls back to legacy signatures.

        Args:
            sf: An authenticated simple_salesforce Salesforce client instance.
            sobject: The target Salesforce object API name (e.g., "Contact").
            operation: The CRUD operation ("insert", "update", "upsert", "delete").
            records: The list of prepared record dicts to send.
            batch_size: Preferred batch size hint for the Bulk API 2.0 client.
            upsert_key: External ID field name for upsert operations (required for upsert).

        Returns:
            Any: The result object or list of result objects from the Bulk API call.

        Raises:
            ValueError: If upsert_key is missing for an upsert operation.
        """
        api = sf.bulk2.__getattr__(sobject)
        fn = getattr(api, operation)

        try:
            # Prefer modern signature
            if operation == "upsert":
                if not upsert_key:
                    raise ValueError("Option 'upsertField' is required for upsert.")
                return fn(records=records, external_id_field=upsert_key, batch_size=batch_size)
            return fn(records=records, batch_size=batch_size)
        except TypeError:
            # Fallback for older versions
            if operation == "upsert":
                if not upsert_key:
                    raise ValueError("Option 'upsertField' is required for upsert.")
                return fn(data=records, external_id_field=upsert_key, batch_size=batch_size)
            return fn(data=records, batch_size=batch_size)

    # ---------- Writer ----------

    def write(self, rows: Iterator[Row]) -> SalesforceCommitMessage:
        """Write records to Salesforce using Bulk API (v1 or v2).

        Builds the records for the current partition, validates upsert keys when applicable,
        connects to Salesforce, runs the Bulk API operation, and returns a commit message.

        Required options:
            - username, password, security_token, sobject
        Optional options:
            - instance_url, domain ("login" or "test")
            - api_version ("1" or "2"), operation ("insert"/"update"/"upsert"/"delete")
            - upsertField/externalIdField (for upsert), batchSize, ignoreNullValues

        Args:
            rows: Iterator over Spark Rows to be written in this partition.

        Returns:
            SalesforceCommitMessage: Summary with partition_id, records_written, errors.

        Raises:
            ValueError: If required options are missing, or upsert key is missing/blank/null for upsert.
            RuntimeError: If Salesforce reports failed records in the job.
            SalesforceAuthenticationFailed: If authentication to Salesforce fails.
            Exception: Any other unexpected errors during the write.
        """
        from simple_salesforce import Salesforce, SalesforceAuthenticationFailed

        ctx = TaskContext.get()
        partition_id = ctx.partitionId() if ctx else -1

        username = (self.options.get("username") or "").strip()
        password = (self.options.get("password") or "").strip()
        security_token = (self.options.get("security_token") or "").strip()
        sobject = (self.options.get("sobject") or "").strip()

        instance_url = (self.options.get("instance_url") or "").strip()
        domain = (self.options.get("domain") or "login").strip()
        api_version = (self.options.get("api_version") or "2").strip()  # "1" or "2"
        operation = (self.options.get("operation") or "insert").strip().lower()
        upsert_key = (self.options.get("upsertField") or self.options.get("externalIdField") or "").strip()
        batch_size = int(self.options.get("batchSize") or "10000")

        if not all([username, password, security_token, sobject]):
            raise ValueError("Missing required Salesforce options: username, password, security_token, sobject")

        # Build records for this partition
        records: List[Dict[str, Any]] = []
        for row in rows:
            record = self._prepare_record(row)
            if record:
                records.append(record)

        if not records:
            return SalesforceCommitMessage(partition_id=partition_id, records_written=0, errors=0)

        # Validate upsert key presence and non-empty values (ADF-like behavior)
        if operation == "upsert":
            if not upsert_key:
                raise ValueError("Option 'upsertField' is required for upsert.")
            missing_indices: List[int] = []
            for idx, rec in enumerate(records):
                val = rec.get(upsert_key, None)
                if val is None or (isinstance(val, str) and val.strip() == ""):
                    missing_indices.append(idx)
            if missing_indices:
                raise ValueError(
                    f"Upsert key '{upsert_key}' is missing/blank/null in {len(missing_indices)} record(s). "
                    f"Example indices (first 10): {missing_indices[:10]} "
                    f"— ensure source supplies a non-null External ID for upsert."
                )

        try:
            # Connect
            connect_args: Dict[str, Any] = {
                "username": username,
                "password": password,
                "security_token": security_token,
                "domain": domain,
            }
            if instance_url:
                connect_args["instance_url"] = instance_url
            sf = Salesforce(**connect_args)

            success = 0
            errors = 0
            failed_preview = ""

            if api_version == "2":
                # Insert/update/upsert/delete via Bulk 2.0
                result_list = self._bulk2_call(sf, sobject, operation, records, batch_size, upsert_key)
                if not isinstance(result_list, list):
                    result_list = [result_list]

                for res in result_list:
                    processed = int(res.get("numberRecordsProcessed", 0))
                    failed = int(res.get("numberRecordsFailed", 0))
                    success += max(0, processed - failed)
                    errors += failed

                    if failed and not failed_preview and res.get("job_id"):
                        try:
                            csv_errs = sf.bulk2.__getattr__(sobject).get_failed_records(res["job_id"])
                            if isinstance(csv_errs, str):
                                failed_preview = csv_errs[:2000]
                        except Exception:
                            pass

            elif api_version == "1":
                # Minimal v1 support; extend similarly to update/upsert/delete if needed
                bulk = sf.bulk.__getattr__(sobject)
                job_result = bulk.insert(records, batch_size=batch_size)
                if isinstance(job_result, list):
                    for r in job_result:
                        if str(r.get("success", "")).lower() == "true":
                            success += 1
                        else:
                            errors += 1
                            if not failed_preview:
                                failed_preview = str(r.get("errors") or r.get("error") or r)[:2000]
                else:
                    success = len(records)

            else:
                raise ValueError(f"Unsupported api_version: {api_version} (use '1' or '2')")

            if errors:
                raise RuntimeError(
                    f"Partition {partition_id} had {errors} failed records.\n--- Failed preview ---\n{failed_preview}"
                )

            return SalesforceCommitMessage(partition_id=partition_id, records_written=success, errors=0)

        except SalesforceAuthenticationFailed as e:
            print(f"Partition {partition_id}: Salesforce authentication failed: {e}")
            raise
        except Exception as e:
            print(f"Partition {partition_id}: Error during write: {e}")
            raise

    def commit(self, messages: List[SalesforceCommitMessage]) -> None:
        """Aggregate and report the total records written after all partitions commit.

        Args:
            messages: A list of SalesforceCommitMessage objects from each partition.

        Returns:
            None
        """
        total = sum(m.records_written for m in messages if m)
        print(f"Write successful. Total records: {total}")

    def abort(self, messages: List[SalesforceCommitMessage]) -> None:
        """Abort handler invoked if the write fails.

        Args:
            messages: A list of SalesforceCommitMessage objects (may be partial or None).

        Returns:
            None
        """
        print("Write aborted.")
