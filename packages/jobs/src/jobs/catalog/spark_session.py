"""Create Spark sessions configured for the Iceberg REST catalog."""

from __future__ import annotations

import os
import shlex

from pyspark.sql import SparkSession

ICEBERG_VERSION = "1.11.0"
SPARK_CATALOG = "iceberg_catalog"
ICEBERG_PACKAGES = (
    f"org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:{ICEBERG_VERSION},"
    f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION},"
    "org.apache.hadoop:hadoop-aws:3.4.2"
)


def _configure_pyspark_submit_args(packages: str) -> None:
    """Make Iceberg packages available when PySpark starts its JVM gateway."""
    arguments = shlex.split(
        os.getenv(
            "PYSPARK_SUBMIT_ARGS",
            "--driver-memory 2g pyspark-shell",
        )
    )

    package_option = next(
        (index for index, argument in enumerate(arguments) if argument == "--packages"),
        None,
    )
    if package_option is not None and package_option + 1 < len(arguments):
        package_index = package_option + 1
        configured_packages = arguments[package_index].split(",")
        for package in packages.split(","):
            if package not in configured_packages:
                configured_packages.append(package)
        arguments[package_index] = ",".join(configured_packages)
    else:
        package_option = next(
            (
                index
                for index, argument in enumerate(arguments)
                if argument.startswith("--packages=")
            ),
            None,
        )
        if package_option is not None:
            configured_packages = arguments[package_option].partition("=")[2].split(",")
            for package in packages.split(","):
                if package not in configured_packages:
                    configured_packages.append(package)
            arguments[package_option] = f"--packages={','.join(configured_packages)}"
        else:
            shell_index = (
                arguments.index("pyspark-shell")
                if "pyspark-shell" in arguments
                else len(arguments)
            )
            arguments[shell_index:shell_index] = ["--packages", packages]

    os.environ["PYSPARK_SUBMIT_ARGS"] = shlex.join(arguments)


def create_spark_session(
    app_name: str = "jobs", master: str | None = None
) -> SparkSession:
    """Create a Spark session configured to access the ``iceberg_catalog`` catalog."""
    bucket = os.getenv("ICEBERG_CATALOG_BUCKET", "lakehouse")
    _configure_pyspark_submit_args(ICEBERG_PACKAGES)
    builder = SparkSession.builder.appName(app_name)
    if master is not None:
        builder = builder.master(master)
    return (
        builder.config("spark.jars.packages", ICEBERG_PACKAGES)
        .config(
            f"spark.sql.catalog.{SPARK_CATALOG}",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config(f"spark.sql.catalog.{SPARK_CATALOG}.type", "rest")
        .config(
            f"spark.sql.catalog.{SPARK_CATALOG}.uri",
            os.getenv("ICEBERG_CATALOG_URI", "http://127.0.0.1:8181"),
        )
        .config(
            f"spark.sql.catalog.{SPARK_CATALOG}.warehouse",
            os.getenv("ICEBERG_WAREHOUSE", f"s3://{bucket}/iceberg"),
        )
        .config(
            f"spark.sql.catalog.{SPARK_CATALOG}.io-impl",
            "org.apache.iceberg.aws.s3.S3FileIO",
        )
        .config(
            f"spark.sql.catalog.{SPARK_CATALOG}.s3.endpoint",
            os.getenv("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:8333"),
        )
        .config(f"spark.sql.catalog.{SPARK_CATALOG}.s3.path-style-access", "true")
        .getOrCreate()
    )


def create_spark_connect_session(
    app_name: str = "jobs", remote_url: str | None = None
) -> SparkSession:
    """Create a client for the configured Spark Connect server."""
    url = remote_url or os.getenv("SPARK_CONNECT_URL", "sc://localhost:15002")
    return SparkSession.builder.remote(url).appName(app_name).getOrCreate()


__all__ = (
    "ICEBERG_PACKAGES",
    "create_spark_connect_session",
    "create_spark_session",
)
