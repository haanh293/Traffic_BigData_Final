import sys
import os
import typing

# --- [FIX 1] TẠO GIẢ LẬP TYPING.IO CHO PYTHON 3.14 ---
if 'typing.io' not in sys.modules:
    import types
    dummy_io = types.ModuleType('typing.io')
    dummy_io.BinaryIO = typing.BinaryIO
    dummy_io.TextIO = typing.TextIO
    sys.modules['typing.io'] = dummy_io

# --- [FIX 2] SỬA LỖI WINDOWS & HADOOP ---
if os.name == 'nt':
    import socketserver
    socketserver.UnixStreamServer = socketserver.TCPServer
    # SỬA QUAN TRỌNG: Dùng dấu / thay vì \ để tránh lỗi mất ký tự
    os.environ['HADOOP_HOME'] = "C:/hadoop"

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, ArrayType, TimestampType
from pyspark.sql.functions import from_json, col, explode, current_timestamp, expr

# --- CẤU HÌNH ---
SCALA_VERSION = '2.12'
SPARK_VERSION = '3.4.1'
PACKAGES = [
    f'com.datastax.spark:spark-cassandra-connector_{SCALA_VERSION}:{SPARK_VERSION}', 
    'org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1'
]

print(f"⏳ Đang khởi động Spark {SPARK_VERSION}...")
spark = SparkSession.builder \
    .appName("TrafficDataProcessor") \
    .config("spark.jars.packages", ",".join(PACKAGES)) \
    .config("spark.cassandra.connection.host", "127.0.0.1") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.driver.extraJavaOptions", "-Dhadoop.home.dir=C:/hadoop") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN") 
print("✅ Spark đã sẵn sàng!")

# --- 1. SCHEMA ---
json_schema = StructType([
    StructField("incidents", ArrayType(
        StructType([
            StructField("type", StringType(), True),
            StructField("geometry", StructType([
                StructField("coordinates", ArrayType(ArrayType(DoubleType())), True)
            ]), True),
            StructField("properties", StructType([
                StructField("magnitudeOfDelay", IntegerType(), True),
                StructField("length", DoubleType(), True),           
                StructField("from", StringType(), True),             
                StructField("to", StringType(), True),               
                StructField("startTime", StringType(), True)
            ]), True)
        ])
    ), True)
])

# --- 2. READ ---
print("📡 Đang lắng nghe thư mục 'data_raw'...")
raw_df = spark.readStream \
    .schema(json_schema) \
    .option("maxFilesPerTrigger", 1) \
    .option("multiLine", True) \
    .json("data_raw") 

# --- 3. TRANSFORM ---
processed_df = (
    raw_df
    .select(explode(col("incidents")).alias("incident"))
    .select(
        expr("uuid()").alias("record_id"), 
        current_timestamp().alias("event_time"),
        col("incident.properties.from").alias("road_name"),
        col("incident.geometry.coordinates").getItem(0).getItem(1).alias("latitude"),
        col("incident.geometry.coordinates").getItem(0).getItem(0).alias("longitude"),
        col("incident.properties.magnitudeOfDelay").alias("delay_seconds"),
        col("incident.properties.length").cast(IntegerType()).alias("length_meters")
    )
    .withColumn("congestion_level", col("delay_seconds") / 100.0)
    .filter(col("road_name").isNotNull() & col("latitude").isNotNull())
)

print("--- Cấu trúc dữ liệu sau khi xử lý ---")
processed_df.printSchema()

# --- 4. WRITE ---
def write_to_cassandra(batch_df, batch_id):
    if batch_df.count() > 0:
        print(f"💾 Đang ghi {batch_df.count()} dòng vào Cassandra...")
        try:
            batch_df.write \
                .format("org.apache.spark.sql.cassandra") \
                .mode("append") \
                .options(table="traffic_data", keyspace="traffic_keyspace") \
                .save()
            print("✅ Ghi thành công!")
        except Exception as e:
            print(f"❌ Lỗi ghi Cassandra: {e}")
    else:
        print("⚠️ Không có dữ liệu trong file này.")

stream_query = processed_df.writeStream \
    .foreachBatch(write_to_cassandra) \
    .outputMode("append") \
    .option("checkpointLocation", "checkpoint_folder") \
    .start()

stream_query.awaitTermination()