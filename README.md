# Проект: Организация Data Lake

## Описание проекта
Построение Data Lake для соцсети. Создание витрин данных для аналитики и рекомендаций.

## Структура Data Lake

Project_7_DataLake_Spark/
├── common/ # общие модули
│ ├── config.py # конфигурация (пути, параметры)
│ └── utils.py # утилиты (spark session, geo, udf)
├── scripts/ # скрипты для построения витрин
│ ├── user_mart.py # витрина пользователей
│ ├── zone_mart.py # гео-витрина по городам
│ └── friends_mart.py # витрина рекомендаций
├── data/ # данные и витрины
│ ├── geo_data_sample/ # исходные данные событий
│ ├── geo.csv # справочник городов
│ ├── user_mart/ # готовая витрина пользователей
│ ├── zone_mart/ # готовая гео-витрина
│ ├── friends_mart/ # готовая витрина рекомендаций
│ └── city_for_message/ # промежуточные данные
└── README.md

## Витрины данных

### user_mart (витрина пользователей)
Поля:
- `user_id` — идентификатор пользователя
- `act_city` — город последнего сообщения
- `event_time` — время последнего события (UTC)
- `home_city` — домашний город (где больше всего сообщений)
- `travel_array` — список посещённых городов в порядке следования
- `travel_count` — количество посещённых городов
- `local_time` — местное время последнего события

### zone_mart (гео-витрина)
Поля:
- `zone_id` — город
- `week` — номер недели
- `month` — месяц
- `week_message`, `week_reaction`, `week_subscription`, `week_user` — события за неделю
- `month_message`, `month_reaction`, `month_subscription`, `month_user` — события за месяц

### friends_mart (витрина рекомендаций)
Поля:
- `user_left`, `user_right` — пара пользователей
- `processed_dttm` — дата расчёта
- `zone_id` — город
- `local_time` — локальное время расчёта

## Технологии
- Apache Spark (PySpark)
- Parquet
- Airflow

## Запуск скриптов

```bash
# Витрина пользователей
spark-submit scripts/user_mart.py

# Гео-витрина
spark-submit scripts/zone_mart.py

# Витрина рекомендаций
spark-submit scripts/friends_mart.py