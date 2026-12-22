---
title: "Nessie + Iceberg + OLake"
---

# OLake via Iceberg

[OLake Go](https://olake.io/docs/) is an open-source EL (Extract-Load) platform that writes Apache Iceberg tables or Parquet files to object storage.
OLake Go can use Nessie as the catalog for Apache Iceberg through the Iceberg REST catalog API.
Refer to the [OLake Nessie catalog documentation](https://olake.io/docs/writers/iceberg/catalog/rest/?rest-catalog=nessie) for more information.

Sample Nessie configuration for the OLake Iceberg writer in `destination.json`:
```json
{
  "type": "ICEBERG",
  "writer": {
    "catalog_type": "nessie",
    "rest_catalog_url": "http://<YOUR_MACHINE_IP>:19120/iceberg/",
    "catalog_name": "olake_iceberg",
    "iceberg_s3_path": "s3://<BUCKET_NAME>",
    "rest_auth_type": "none",
    "s3_endpoint": "http://<YOUR_MACHINE_IP>:9000/",
    "aws_access_key": "<AWS_ACCESS_KEY>",
    "aws_secret_key": "<AWS_SECRET_KEY>",
    "aws_region": "<AWS_REGION>",
    "arrow_writes": false
  }
}
```
