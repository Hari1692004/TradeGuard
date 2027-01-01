"""Build step: put the Delta and Kafka jars beside Spark's own."""

import re
import shutil
from pathlib import Path

import pyspark
from delta import configure_spark_with_delta_pip

IVY = Path("/tmp/ivy")
KAFKA = f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}"

builder = pyspark.sql.SparkSession.builder.master("local[1]").config("spark.jars.ivy", str(IVY))
spark = configure_spark_with_delta_pip(builder, extra_packages=[KAFKA]).getOrCreate()
print("resolved", spark.conf.get("spark.jars.packages"))
spark.stop()


def artifact(jar_name: str) -> str:
    """`snappy-java-1.1.10.8.jar` -> `snappy-java`"""
    return re.sub(r"-\d[^-]*(-\d+)?\.jar$", "", jar_name)


target = Path(pyspark.__file__).parent / "jars"
bundled = {artifact(jar.name) for jar in target.glob("*.jar")}
for jar in sorted((IVY / "jars").glob("*.jar")):
    # Ivy names files group_artifact-version.jar. Two versions of one library on the
    # classpath fail in confusing ways, so Spark's own copy always wins.
    name = jar.name.split("_", 1)[1]
    if artifact(name) in bundled:
        print("skipped", name)
    else:
        shutil.copy(jar, target / name)
        print("added", name)
