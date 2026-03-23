from pyspark.sql import functions as F
from pyspark.sql.window import Window
from common.utils import get_spark_session, load_geo, get_broadcast_geo, get_timezones_df
from common.config import PATHS

def main():
    spark = get_spark_session()

    user_mart = spark.read.parquet(PATHS["user_mart"])
    print(f"Загружено пользователей: {user_mart.count()}")

    events_df = spark.read.parquet(PATHS["events"])
    print(f"Загружено событий: {events_df.count()}")

    user_last_city = user_mart.select("user_id", F.col("act_city").alias("last_city"))

    reactions_df = events_df.filter(F.col("event_type") == "reaction")\
            .filter(F.col("event.reaction_from").isNotNull())\
            .select(
            F.col("event.reaction_from").alias("user_id"),
            F.col("event.datetime").alias("event_time"),
            F.lit("reaction").alias("event_type")
        )\
        .join(user_last_city, on="user_id", how="left")\
        .filter(F.col("last_city").isNotNull())\
        .select("user_id", "event_time", "event_type", F.col("last_city").alias("zone_id"))

    subscriptions_df = events_df.filter(F.col("event_type") == "subscription")\
        .filter(F.col("event.user").isNotNull())\
        .select(
            F.col("event.user").alias("user_id"),
            F.col("event.datetime").alias("event_time"),
            F.lit("subscription").alias("event_type")
        )\
        .join(user_last_city, on="user_id", how="left")\
        .filter(F.col("last_city").isNotNull())\
        .select("user_id", "event_time","event_type", F.col("last_city").alias("zone_id"))

    print(f"Реакций с городами: {reactions_df.count()}")
    print(f"Подписок с городами: {subscriptions_df.count()}")

    city_for_message = spark.read.parquet(PATHS["city_for_message"])
    print(f"Загружено сообщений с городами: {city_for_message.count()}")
    messages_with_city = city_for_message.select(
        F.col("user_id"),
        F.col("event_time"),
        F.lit("message").alias("event_type"),
        F.col("city").alias("zone_id")
    )

    registrations_df = messages_with_city.withColumn(
        "rank", F.row_number().over(Window.partitionBy("user_id").orderBy("event_time")))\
        .filter(F.col("rank") == 1)\
        .select(
            F.col("user_id"),
            F.col("event_time"),
            F.lit("registration").alias("event_type"),
            F.col("zone_id"))

    all_events = messages_with_city.union(reactions_df).union(subscriptions_df).union(registrations_df)
    print(f"Всего событий: {all_events.count()}")

    weekly = all_events.withColumn("week", F.weekofyear("event_time")) \
        .withColumn("month", F.month("event_time")) \
        .groupBy("zone_id", "week", "month") \
        .agg(
            F.count(F.when(F.col("event_type") == "message", 1)).alias("week_message"),
            F.count(F.when(F.col("event_type") == "reaction", 1)).alias("week_reaction"),
            F.count(F.when(F.col("event_type") == "subscription", 1)).alias("week_subscription"),
            F.count(F.when(F.col("event_type") == "registration", 1)).alias("week_user")
        )

    monthly = all_events.withColumn("month", F.month("event_time")) \
        .groupBy("zone_id", "month") \
        .agg(
            F.count(F.when(F.col("event_type") == "message", 1)).alias("month_message"),
            F.count(F.when(F.col("event_type") == "reaction", 1)).alias("month_reaction"),
            F.count(F.when(F.col("event_type") == "subscription", 1)).alias("month_subscription"),
            F.count(F.when(F.col("event_type") == "registration", 1)).alias("month_user")
        )

    zone_mart = weekly.join(monthly, on=["zone_id", "month"], how="left")

    zone_mart.write.mode("overwrite").parquet(PATHS["zone_mart"])
    print(f"Витрина сохранена в {PATHS['zone_mart']}")

if __name__ == "__main__":
    main()
