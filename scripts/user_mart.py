from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common.utils import (
    get_spark_session, load_geo, get_broadcast_geo,
    get_timezones_df
)
from common.config import PATHS
import math
from pyspark.sql.types import DoubleType

R = 6371

def haversine_distance(lat1, lon1, lat2, lon2):
    """Расчет расстояния между точками (гаверсинусы)"""
    if None in [lat1, lon1, lat2, lon2]:
        return None
    lat1_r = math.radians(lat1)
    lon1_r = math.radians(lon1)
    lat2_r = math.radians(lat2)
    lon2_r = math.radians(lon2)
    dlat = lat2_r - lat1_r
    dlon = lon2_r - lon1_r
    a = math.sin(dlat/2)**2 + math.cos(lat1_r) * math.cos(lat2_r) * math.sin(dlon/2)**2
    c = 2 * math.asin(math.sqrt(a))
    return R * c

def main():
    spark = get_spark_session()

    events_df = spark.read.parquet(PATHS["events"])
    geo_df = load_geo(spark, PATHS["geo"])
    geo_broadcast = get_broadcast_geo(geo_df)
    distance_udf = F.udf(haversine_distance, DoubleType())

    messages_df = events_df.filter(F.col("event_type") == "message") \
        .select(
            F.col("lat"),
            F.col("lon"),
            F.col("event.message_from").alias("user_id"),
            F.coalesce(F.col("event.datetime"), F.col("event.message_ts")).alias("event_time")
            )


    cross_df = messages_df.crossJoin(geo_broadcast)
    cross_df = cross_df.withColumn(
        "distance", distance_udf(F.col('lat'), F.col('lon'), F.col("city_lat"), F.col('city_lng')))

    window_spec = Window.partitionBy("user_id", "event_time").orderBy("distance")
    city_for_message = cross_df.withColumn(
        "rank",
        F.row_number().over(window_spec)
    ).filter(F.col("rank") == 1)\
    .select("user_id", "event_time","city", "distance")

    city_for_message.write.mode("overwrite").parquet(PATHS["city_for_message"])

    window_user = Window.partitionBy("user_id").orderBy(F.col("event_time").desc())
    user_act_city = city_for_message.withColumn(
        "rank",
        F.row_number().over(window_user)
    ).filter(F.col("rank") == 1)\
     .select("user_id", F.col("city").alias("act_city"), "event_time")

    user_city_counts = city_for_message.groupBy("user_id", "city")\
        .agg(F.count('*').alias("msg_count"))
    window_home = Window.partitionBy("user_id").orderBy(F.col("msg_count").desc())
    user_home_city = user_city_counts.withColumn(
        "rank",
        F.row_number().over(window_home)
    ).filter(F.col("rank") == 1)\
     .select("user_id", F.col("city").alias("home_city"))



    window_seq = Window.partitionBy("user_id").orderBy("event_time")
    user_travel = city_for_message.withColumn("seq", F.row_number().over(window_seq))\
        .select("user_id", "city", "seq")\
        .orderBy("user_id", "seq")
    user_travel_agg = user_travel.groupBy("user_id")\
        .agg(
            F.collect_list("city").alias("travel_array"),
            F.count("city").alias("travel_count")
        )

    timezone_df = get_timezones_df(spark)

    user_act_with_tz = user_act_city.join(timezone_df, user_act_city.act_city == timezone_df.city, "left")\
        .select("user_id", "act_city", "event_time", "timezone")

    user_act_with_tz = user_act_with_tz.withColumn(
        "local_time",
        F.from_utc_timestamp(F.col("event_time"), F.col("timezone")))

    user_mart_final = user_act_city.join(user_home_city, on="user_id", how="left") \
        .join(user_travel_agg, on="user_id", how="left") \
        .join(user_act_with_tz.select("user_id", "local_time"), on="user_id", how="left")

    user_mart_final.write.mode("overwrite").parquet(PATHS["user_mart"])
    print(f"Витрина сохранена в {PATHS['user_mart']}")

    spark.stop()

if __name__ == "__main__":
    main()