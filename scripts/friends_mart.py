from pyspark.sql import functions as F
from common.utils import get_spark_session, load_geo
from common.config import PATHS
from datetime import datetime
from common.utils import get_distance_udf


def main():
    spark = get_spark_session()

    events_df = spark.read.parquet(PATHS["events"])

    subscriptions = events_df.filter(F.col("event_type") == "subscription")\
        .filter(F.col("event.user").isNotNull())\
        .select(
            F.col("event.user").alias("user_id"),
            F.col("event.subscription_channel").alias("channel_id")
        )

    print(f"Подписок: {subscriptions.count()}")

    channel_pairs = subscriptions.alias("s1")\
        .join(subscriptions.alias("s2"),
              (F.col("s1.channel_id") == F.col("s2.channel_id"))&
              (F.col("s1.user_id") < F.col ("s2.user_id")),
              how="inner")\
        .select(
            F.col("s1.user_id").alias("user_left"),
            F.col("s2.user_id").alias("user_right"),
            F.col("s1.channel_id")
        )
    print(f"Пар пользователей на общих каналах: {channel_pairs.count()}")

    messages = events_df.filter(F.col("event_type") == "message") \
        .filter(F.col("event.message_to").isNotNull()) \
        .select(
        F.col("event.message_from").alias("from_user"),
        F.col("event.message_to").alias("to_user")
    )

    print(f"Сообщений: {messages.count()}")

    chatted_pairs = messages.select(
        F.least(F.col("from_user"), F.col("to_user")).alias("user_left"),
        F.greatest(F.col("from_user"), F.col("to_user")).alias("user_right")
        ).distinct()

    candidate_pairs = channel_pairs.join(
        chatted_pairs,
        on=["user_left", "user_right"],
        how="left_anti"
        )
    print(f"Пар после исключения переписывавшихся: {candidate_pairs.count()}")

    user_coords = spark.read.parquet(PATHS["user_mart"]).select("user_id", "act_city")

    geo_df = load_geo(spark, PATHS["geo"])

    user_with_coords = user_coords.join(geo_df, user_coords.act_city == geo_df.city,
    "left")\
        .select("user_id", "act_city", "lat", "lng")

    pairs_with_left = candidate_pairs\
        .join(user_with_coords.alias("left_coords"),
              F.col("user_left") == F.col("left_coords.user_id"),
              how="inner")\
        .select(F.col("user_left"),
            F.col("user_right"),
            F.col("channel_id"),
            F.col("lat").alias("lat_left"),
            F.col("lng").alias("lng_left")
        )

    pairs_with_both = pairs_with_left\
        .join(user_with_coords.alias("right_coords"),
              F.col("user_right") == F.col("right_coords.user_id"),
              how="inner")\
        .select(F.col("user_left"),
            F.col("user_right"),
            F.col("channel_id"),
            F.col("lat").alias("lat_left"),
            F.col("lng").alias("lng_left"),
            F.col("right_coords.lat").alias("lat_right"),
            F.col("right_coords.lng").alias("lng_right")
        )

    distance_udf = get_distance_udf()

    pairs_with_dist = pairs_with_both.withColumn(
        "distance",
        distance_udf(F.col("lat_left"), F.col("lng_left"), F.col("lat_right"), F.col("lng_right"))
    )

    friends_pairs = pairs_with_dist.filter(F.col("distance") <=1)
    print(f"Пар с расстоянием ≤ 1 км: {friends_pairs.count()}")

    friends_mart = friends_pairs \
        .join(geo_df,
              (F.col("lat_left") == geo_df.lat) & (F.col("lng_left") == geo_df.lng),
              how="left") \
        .select(
            F.col("user_left"),
            F.col("user_right"),
            F.lit(datetime.now().strftime("%Y-%m-%d %H:%M:%S")).alias("processed_dttm"),
            F.col("city").alias("zone_id"),
            F.lit(datetime.now().strftime("%Y-%m-%d %H:%M:%S")).alias("local_time")
        )

    friends_mart.write.mode("overwrite").parquet(PATHS["friends_mart"])
    print(f"Витрина сохранена в {PATHS['friends_mart']}")

    spark.stop()

if __name__ == "__main__":
    main()