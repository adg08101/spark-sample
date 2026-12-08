import os
from pyspark.sql import SparkSession


def get_connect_url() -> str:
    return os.getenv("SPARK_CONNECT_URL", "sc://localhost:15002")


def create_spark_session(app_name: str = "SparkAcademyExecutor") -> SparkSession:
    connect_url = get_connect_url()
    return SparkSession.builder.appName(app_name).remote(connect_url).getOrCreate()


def spark_health() -> dict:
    try:
        spark = create_spark_session("SparkAcademyHealth")
        version = spark.version
        return {
            "connected": True,
            "connectUrl": get_connect_url(),
            "sparkVersion": version,
            "error": None,
        }
    except Exception as exc:
        return {
            "connected": False,
            "connectUrl": get_connect_url(),
            "sparkVersion": None,
            "error": str(exc),
        }
