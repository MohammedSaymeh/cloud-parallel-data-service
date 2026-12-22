# C-04: Azure Deployment and Storage

## Deployment architecture

The application was deployed using Azure for Students in Austria East
with a hybrid Spark standalone cluster.

| Component | Configuration |
|---|---|
| Master VM | Standard_B2s_v2, 2 vCPUs, 8 GB RAM |
| Worker VM | Standard_B4s_v2, 4 vCPUs, 16 GB RAM |
| ACI | Six Linux container instances |
| Spark workers | Two on the worker VM and six on ACI |
| Spark capacity | 8 advertised executor cores, 16 GiB worker memory |
| Executor configuration | 1 core, 768 MiB memory |
| Runtime | Ubuntu 24.04, Python 3.12, Java 21, PySpark 4.3.0 |
| Shared storage | Azure Files, Standard LRS, SMB |
| Virtual network | Private VM and ACI subnets |
| Outbound access | Azure NAT Gateway |

The two VM worker processes share one VM. Eight Spark workers do
not represent eight separate virtual machines.

## Network and application access

- Spark Master: spark://10.42.1.4:7077
- Master dashboard: http://10.42.1.4:8080
- Backend: http://127.0.0.1:8000
- Frontend: http://127.0.0.1:8000/ui/
- Spark block manager port: 7338

Spark services remain inside the virtual network.
The application is accessed using an SSH tunnel, not a public
unauthenticated HTTP endpoint.

Example:

    ssh -N -L 18000:127.0.0.1:8000 cloudadmin@MASTER_PUBLIC_IP

Demo URL after connecting:

    http://127.0.0.1:18000/ui/

SSH ingress is restricted to the authorized client IP address.

## Deployment configuration

Install the Python dependencies using backend/requirements-lock.txt.
Use compatible Python and Spark versions on the driver and all workers.

The Azure runtime uses the following environment settings:

    CLOUD_STORAGE_PATH=/mnt/cloud-datasets
    SPARK_MASTER_URL=spark://10.42.1.4:7077
    SPARK_AVAILABLE_WORKERS=8
    SPARK_WORKER_CORES=1
    SPARK_DRIVER_MEMORY=1g
    SPARK_EXECUTOR_MEMORY=768m
    SPARK_DRIVER_HOST=10.42.1.4
    SPARK_LOCAL_IP=10.42.1.4
    SPARK_CONF_DIR=/etc/cloud-parallel/spark-conf
    PYSPARK_PYTHON=/home/cloudadmin/cloud-project/.venv/bin/python
    JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64

The application runs under systemd with a single Uvicorn process:

    python -m uvicorn main:app --host 127.0.0.1 --port 8000 --workers 1

Run this command from the backend directory using the project's
virtual environment.

The frontend is served at /ui/ using FastAPI StaticFiles.
When running locally, the existing API URL and storage defaults
remain available.

## Shared storage

Mount the Azure Files share at /mnt/cloud-datasets on both VMs
and all six ACI workers.

The VM mounts use SMB 3.1.1 with encryption and restricted permissions.
Keep credentials in protected files outside the repository.

Configure Azure Files network access for the relevant subnets.
Configure ACI Azure Files volumes using the same mount path.

The API uses the shared mount for datasets and Spark job files.
SQLite job metadata remains on the Master's persistent disk.

The benchmark datasets are:

- benchmark/yellow_tripdata_2024-01.parquet
- benchmark/online_retail.csv

Before starting distributed jobs, verify that all workers can
read both files.

## Startup and operational checks

1. Start the virtual machines and six container instances.
2. Verify the shared storage mount on every node.
3. Verify eight registered Spark workers.
4. Start the API service and check its health endpoint.
5. Open the frontend through the SSH tunnel.
6. Submit a distributed job and verify executor allocation.

The VM worker services use RequiresMountsFor=/mnt/cloud-datasets
to prevent startup without the shared storage mount.

Health checks on the Master:

    systemctl is-active cloud-parallel-api.service
    curl -fsS http://127.0.0.1:8000/
    curl -fsS http://127.0.0.1:8000/ui/
    curl -fsS http://10.42.1.4:8080/json/
    mountpoint /mnt/cloud-datasets

## Resource management

Stop container instances and deallocate both VMs when experiments
and demonstrations are finished.

Persistent disks, storage and reserved network resources may
continue to incur costs. Review the subscription credit and
resource inventory.

A NAT Gateway that is no longer required can be removed after
detaching it from its subnets. Recreate and reattach it before
restarting workloads that require outbound access.

Do not delete persistent datasets or the job database when
pausing the deployment.

## Validation evidence

- Local API unit tests: 14/14 passed.
- Azure API health endpoint: passed.
- Azure frontend HTTP response: 200.
- Distributed storage verification: 8/8 workers passed.
- Official benchmark: 24/24 successful measured rounds.
- Warmup rounds recorded: 8.
- Measured executor count matched the requested count in all
  24 measured rounds.

The benchmark was executed against deployed base commit 740a279
with the Azure runtime adaptations included in this change.

Run identifier: official-20261221T220748Z.

Original benchmark CSV, JSON, report, charts and checksums were
preserved in the verified benchmark evidence archive.

## Current limitations

- Provisioning and infrastructure configuration were performed
  manually using Azure CLI and Linux service configuration.
- Automatic infrastructure provisioning is not included.
- The service is intended for a controlled academic demonstration.
- Authentication and production-grade public hosting are outside
  the scope of this deployment.

Never commit storage keys, SSH private keys, credentials,
database files or generated runtime logs.
