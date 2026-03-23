import os

BASE_DIR = "/home/jovyan/Project_7_DataLake_Spark"

PATHS = {
    "events": os.path.join(BASE_DIR, "data/geo_data_sample"),
    "geo": os.path.join(BASE_DIR, "data/geo.csv"),
    "user_mart": os.path.join(BASE_DIR, "data/user_mart"),
    "zone_mart": os.path.join(BASE_DIR, "data/zone_mart"),
    "friends_mart": os.path.join(BASE_DIR, "data/friends_mart"),
    "city_for_message": os.path.join(BASE_DIR, "data/city_for_message")
}

SPARK_CONFIG = {
    "app_name": "DataLakeProject",
    "driver_memory": "4g",
    "executor_memory": "4g",
    "driver_max_result_size": "2g"
}

