# Cron reference cases

The cron cases follow Apache Airflow 3.1.7's CronMixin implementation in
https://github.com/apache/airflow/blob/3.1.7/airflow-core/src/airflow/timetables/_cron.py
and its timezone conversion helpers in
https://github.com/apache/airflow/blob/3.1.7/shared/timezones/src/airflow_shared/timezones/timezone.py.
They were calculated using croniter 6.2.4 and Pendulum 3.3.0. The cases cover
fixed schedules, hourly schedules, and clock changes in Berlin, New York, and
Lord Howe Island.
