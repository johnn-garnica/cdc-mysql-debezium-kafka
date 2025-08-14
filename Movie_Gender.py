import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import when, col, from_json
from pyspark.sql.types import StructType, StructField, StringType, LongType
import mysql.connector

load_dotenv()

spark = SparkSession.builder \
    .appName("KafkaCDC_Movie_Gender") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,mysql:mysql-connector-java:8.0.33") \
    .getOrCreate()

df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "mysql-connector.db_movies_netflix_transact.Movie_Gender") \
    .option("startingOffsets", "latest") \
    .load()

movie_gender_schema = StructType([
    StructField("movieId", StringType(), True),
    StructField("genderId", StringType(), True),
])

cdc_schema = StructType([
    StructField("before", movie_gender_schema),
    StructField("after", movie_gender_schema),
])

key_schema = StructType([
    StructField("movieId", StringType(), True)
])

df_parsed = df_kafka.withColumn("parsed", from_json(col("value").cast("string"), cdc_schema))
df_parsed = df_parsed.withColumn("key", from_json(col("key").cast("string"), key_schema))

df_result = df_parsed.select(
    col("key.movieId").alias("key"),
    col("parsed.before").alias("before"),
    col("parsed.after").alias("after"),
)

df_result = df_result.withColumn("operation_type",
    when((col("before").isNull()) & (col("after").isNotNull()), "INSERT")
    .when((col("before").isNotNull()) & (col("after").isNotNull()), "UPDATE")  
    .when((col("before").isNotNull()) & (col("after").isNull()), "DELETE")
    .otherwise("UNKNOWN")
)

df_after_fields = df_result.select(
    col("key"),
    col("operation_type"),
    col("after.movieId").alias("movieId"),
    col("after.genderId").alias("genderId"),
)

def execute_updates(updates_df):
    conn = mysql.connector.connect(
        host="localhost",
        port=3307,
        user=os.getenv("MYSQL_USER_REPLICA"),
        password=os.getenv("MYSQL_PASSWORD_REPLICA"),
        database=os.getenv("MYSQL_DATABASE_REPLICA")
    )
    cursor = conn.cursor()
    
    update_sql = """
        UPDATE Movie_Gender 
        SET genderId = %s
        WHERE movieId = %s
    """
    
    for row in updates_df.collect():
        cursor.execute(update_sql, (
            row.genderId, row.movieId
        ))
    
    conn.commit()
    cursor.close()
    conn.close()

def execute_deletes(deletes_df):
    conn = mysql.connector.connect(
        host="localhost",
        port=3307,
        user=os.getenv("MYSQL_USER_REPLICA"),
        password=os.getenv("MYSQL_PASSWORD_REPLICA"),
        database=os.getenv("MYSQL_DATABASE_REPLICA")
    )
    cursor = conn.cursor()
    
    delete_sql = "DELETE FROM Movie_Gender WHERE movieId = %s"
    
    for row in deletes_df.collect():
        cursor.execute(delete_sql, (row.key,))
    
    conn.commit()
    cursor.close()
    conn.close()

def handle_cdc_operations(df, epoch_id):
    print(f"[MOVIE_GENDER] Processing batch {epoch_id} with {df.count()} records")
    
    # Separar operaciones
    inserts = df.filter(col("operation_type") == "INSERT")
    updates = df.filter(col("operation_type") == "UPDATE")
    deletes = df.filter(col("operation_type") == "DELETE")
    
    # Manejar INSERTs con Spark JDBC
    if inserts.count() > 0:
        print(f"[MOVIE_GENDER] Inserting {inserts.count()} new records")
        inserts.select("movieId", "genderId") \
            .write \
            .format("jdbc") \
            .option("url", f"jdbc:mysql://localhost:3307/{os.getenv('MYSQL_DATABASE_REPLICA')}") \
            .option("dbtable", "Movie_Gender") \
            .option("user", os.getenv("MYSQL_USER_REPLICA")) \
            .option("password", os.getenv("MYSQL_PASSWORD_REPLICA")) \
            .option("driver", "com.mysql.cj.jdbc.Driver") \
            .mode("append") \
            .save()
        print("[MOVIE GENDER] INSERTs completed")
    
    if updates.count() > 0:
        print(f"[MOVIE_GENDER] Updating {updates.count()} records with MySQL Connector")
        updates_clean = updates.filter(col("movieId").isNotNull())
        execute_updates(updates_clean)
        print("[MOVIE GENDER] UPDATEs completed")
    
    if deletes.count() > 0:
        print(f"[MOVIE_GENDER] Deleting {deletes.count()} records with MySQL Connector")
        execute_deletes(deletes)
        print("[MOVIE_GENDER] DELETEs completed")

mysql_query = df_after_fields.writeStream \
    .foreachBatch(handle_cdc_operations) \
    .outputMode("append") \
    .start()

mysql_query.awaitTermination()