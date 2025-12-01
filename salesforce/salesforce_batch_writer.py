# salesforce_batch_writer.py
#
# PySpark Python Data Source API (Spark 4.0 / DBR 15.4+) for batch writing to Salesforce using the Bulk API.
# Supports Bulk API V1 and V2.
#
# Dependencies:
# %pip install simple-salesforce
#
# Usage:
# spark.dataSource.register(SalesforceBatchDataSource)  # Required before use
# df.write.format("salesforce-batch").mode("append") \
#   .option("username", "your_username") \
#   .option("password", "your_password") \
#   .option("security_token", "your_security_token") \
#   .option("sobject", "Account") \
#   .option("instance_url", "https://test.salesforce.com") \
#   .option("api_version", "2") \
#   .option("batchSize", "20000") \
#   .save()

from dataclasses import dataclass
from typing import Iterator, List, Dict, Any
from pyspark.sql.datasource import DataSource, DataSourceWriter, WriterCommitMessage
from pyspark.sql.types import StructType
from pyspark.sql import Row
from pyspark import TaskContext

@dataclass
class SalesforceCommitMessage(WriterCommitMessage):
    partition_id: int
    records_written: int
    errors: int

class SalesforceBatchDataSource(DataSource):
    """
    PySpark DataSource for writing to Salesforce using Bulk API.
    Supports both Bulk API v1 and v2 for high-throughput data loading.
    """
    
    @classmethod
    def name(cls):
        return "salesforce-batch"

    def schema(self):
        # Writing uses the incoming DataFrame schema; no fixed sink schema
        return None

    def writer(self, schema: StructType, overwrite: bool):
        """Create a writer instance for the given schema."""
        return SalesforceBatchWriter(self.options, schema)

class SalesforceBatchWriter(DataSourceWriter):
    """
    DataSourceWriter implementation for Salesforce Bulk API operations.
    Handles both authentication and bulk data upload to Salesforce objects.
    """
    
    def __init__(self, options: Dict[str, str], schema: StructType):
        self.options = options
        self.schema = schema

    def _bulk2_insert(self, sf, sobject: str, records: List[Dict[str, Any]], batch_size: int):
        """
        Execute Bulk API 2.0 insert with compatibility for different simple-salesforce versions.
        
        Args:
            sf: Salesforce connection object
            sobject: Salesforce object name (e.g., 'Account')
            records: List of record dictionaries to insert
            batch_size: Number of records per batch
            
        Returns:
            List of job summaries from Salesforce
        """
        try:
            # Try 'records=' parameter (newer simple-salesforce versions)
            return sf.bulk2.__getattr__(sobject).insert(records=records, batch_size=batch_size)
        except TypeError:
            # Fall back to 'data=' parameter (older simple-salesforce versions)
            return sf.bulk2.__getattr__(sobject).insert(data=records, batch_size=batch_size)


    def write(self, rows: Iterator[Row]) -> SalesforceCommitMessage:
        """
        Write rows to Salesforce using Bulk API.
        
        Args:
            rows: Iterator of PySpark Row objects to write
            
        Returns:
            SalesforceCommitMessage with write statistics
        """
        # Import inside method to meet serialization requirements on executors
        from simple_salesforce import Salesforce, SalesforceAuthenticationFailed

        ctx = TaskContext.get()
        partition_id = ctx.partitionId()

        username = self.options.get("username")
        password = self.options.get("password")
        security_token = self.options.get("security_token")
        sobject = self.options.get("sobject")
        instance_url = (self.options.get("instance_url") or "").strip()
        domain = (self.options.get("domain") or "login").strip()
        api_version = self.options.get("api_version", "1")  # "1" (Bulk V1) or "2" (Bulk V2)

        if not all([username, password, security_token, sobject]):
            raise ValueError("Missing required Salesforce options: 'username', 'password', 'security_token', 'sobject'")

        # Collect iterator to a list of dicts for bulk insert
        data_to_upload: List[Dict[str, Any]] = [row.asDict() for row in rows]

        if not data_to_upload:
            print(f"Partition {partition_id}: No rows to write.")
            return SalesforceCommitMessage(partition_id=partition_id, records_written=0, errors=0)

        try:
            if instance_url:
                sf = Salesforce(
                    username=username,
                    password=password,
                    security_token=security_token,
                    instance_url=instance_url,
                )
            else:
                sf = Salesforce(
                    username=username,
                    password=password,
                    security_token=security_token,
                    domain=domain,
                )

            # This batch_size is used by simple-salesforce to chunk *within* one job
            batch_size = int(self.options.get("batchSize", "10000"))
            success = 0
            errors = 0
            failed_records_preview = ""

            print(f"Partition {partition_id}: Uploading {len(data_to_upload)} rows to {sobject} via Bulk API V{api_version}...")
            
            # Submit all records in this partition as one job
            # The 'batch_size' param tells simple-salesforce how to chunk the data *within* that single job
            if api_version == "2":
                job_summaries = self._bulk2_insert(sf, sobject, data_to_upload, batch_size)
                
                for summary in job_summaries:
                    num_processed = int(summary.get("numberRecordsProcessed", 0))
                    num_failed = int(summary.get("numberRecordsFailed", 0))
                    success += max(0, num_processed - num_failed)
                    errors += max(0, num_failed)

                    print(f"Partition {partition_id} job {summary.get('job_id')} summary: "
                        f"processed={num_processed}, failed={num_failed}, total={summary.get('numberRecordsTotal')}")

                    if num_failed > 0 and summary.get("job_id"):
                        try:
                            failed_csv = sf.bulk2.__getattr__(sobject).get_failed_records(summary["job_id"])
                            if isinstance(failed_csv, str):
                                preview = failed_csv[:2048]
                                print(f"Partition {partition_id} job {summary['job_id']} failed records (preview):\n"
                                    f"{preview}")
                                
                                # Store the first error preview to bubble up to the driver
                                if not failed_records_preview:
                                    failed_records_preview = preview
                        except Exception as e:
                            print(f"Partition {partition_id}: Could not retrieve failed records: {e}")
            
            elif api_version == "1":
                # Bulk API v1 implementation
                job_result = sf.bulk.__getattr__(sobject).insert(data_to_upload, batch_size=batch_size)
                
                if isinstance(job_result, list):
                    for result in job_result:
                        if result.get("success", "").lower() == "true":
                            success += 1
                        else:
                            errors += 1
                            if not failed_records_preview and result.get("error"):
                                failed_records_preview = f"Error: {result['error']}"
                else:
                    # Handle single result case
                    if job_result.get("success", "").lower() == "true":
                        success = len(data_to_upload)
                    else:
                        errors = len(data_to_upload)
                        if job_result.get("error"):
                            failed_records_preview = f"Error: {job_result['error']}"
                            
                print(f"Partition {partition_id} Bulk API v1 summary: success={success}, failed={errors}")
            
            else:
                raise ValueError(f"Unsupported API version: {api_version}. Use '1' or '2'.")
            
            if errors > 0:
                # Create a detailed error message to send back to the driver
                error_message = f"Partition {partition_id} encountered {errors} errors during Bulk API insert."
                if failed_records_preview:
                    error_message += f"\n\n--- Salesforce Error Preview ---\n{failed_records_preview}"
                raise RuntimeError(error_message)

            print(f"Partition {partition_id}: Successfully committed {success} records.")
            return SalesforceCommitMessage(partition_id=partition_id, records_written=success, errors=0)

        except SalesforceAuthenticationFailed as e:
            print(f"Partition {partition_id}: Salesforce authentication failed: {e}")
            raise
        except Exception as e:
            print(f"Partition {partition_id}: Error during write: {e}")
            raise

    def commit(self, messages: List[SalesforceCommitMessage]) -> None:
        total_written = sum(m.records_written for m in messages if m is not None)
        total_errors = sum(m.errors for m in messages if m is not None)
        print(f"Salesforce batch write job committed. Total records written: {total_written}, errors: {total_errors}")

    def abort(self, messages: List[SalesforceCommitMessage]) -> None:
        failed_partitions = sum((m is None or m.errors > 0) for m in messages)
        print(f"Salesforce batch write job aborted. Failed partitions: {failed_partitions}")
