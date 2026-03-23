from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
from pyspark.sql.functions import broadcast
import math
from common.config import SPARK_CONFIG, R

def get_spark_session():
    """Создание и настройка Spark сессии"""
    spark = SparkSession.builder \
        .appName(SPARK_CONFIG["app_name"]) \
        .config("spark.driver.memory", SPARK_CONFIG["driver_memory"]) \
        .config("spark.executor.memory", SPARK_CONFIG["executor_memory"]) \
        .config("spark.driver.maxResultSize", SPARK_CONFIG["driver_max_result_size"]) \
        .getOrCreate()
    return spark

def load_geo(spark, geo_path):
    """Загрузка и подготовка geo.csv"""
    geo_df = spark.read.option("header", "true").option("delimiter", ";").csv(geo_path)
    geo_df = geo_df.withColumn("lat", F.regexp_replace(F.col("lat"), ",", ".").cast(DoubleType())) \
                   .withColumn("lng", F.regexp_replace(F.col("lng"), ",", ".").cast(DoubleType()))
    return geo_df

def get_broadcast_geo(geo_df):
    """Подготовка geo_df для broadcast join"""
    geo_broadcast = geo_df.select(
        F.col("city"),
        F.col("lat").alias("city_lat"),
        F.col("lng").alias("city_lng")
    )
    return broadcast(geo_broadcast)


def get_distance_udf():
    """Возвращает UDF для расчета расстояния"""
    return F.udf(haversine_distance, DoubleType())

def get_timezones_df(spark):
    """Возвращает DataFrame с часовыми поясами"""
    timezones = [
        ("Sydney", "Australia/Sydney"), ("Melbourne", "Australia/Melbourne"),
        ("Brisbane", "Australia/Brisbane"), ("Perth", "Australia/Perth"),
        ("Adelaide", "Australia/Adelaide"), ("Gold Coast", "Australia/Brisbane"),
        ("Cranbourne", "Australia/Melbourne"), ("Canberra", "Australia/Sydney"),
        ("Newcastle", "Australia/Sydney"), ("Wollongong", "Australia/Sydney"),
        ("Geelong", "Australia/Melbourne"), ("Hobart", "Australia/Hobart"),
        ("Townsville", "Australia/Brisbane"), ("Ipswich", "Australia/Brisbane"),
        ("Cairns", "Australia/Brisbane"), ("Toowoomba", "Australia/Brisbane"),
        ("Darwin", "Australia/Darwin"), ("Ballarat", "Australia/Melbourne"),
        ("Bendigo", "Australia/Melbourne"), ("Launceston", "Australia/Hobart"),
        ("Mackay", "Australia/Brisbane"), ("Rockhampton", "Australia/Brisbane"),
        ("Maitland", "Australia/Sydney"), ("Bunbury", "Australia/Perth")
    ]
    return spark.createDataFrame(timezones, ["city", "timezone"])