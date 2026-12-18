# Лабораторная работа № 6. Пакетная обработка больших данных

Левин К.В., J3314. VK Education. Вариант «Python-разработка» из [ДЗ № 3](https://github.com/theJorDea/vk-de-lab3).

- [Отчёт PDF](main.pdf) и [исходник LaTeX](main.tex).
- [Результаты расчёта](results.csv), [журнал Spark](spark.log), [проверка архива](verify.log).
- [Архив Iceberg с каталогом SQLite, таблицами Silver и Gold, включая обе версии витрины](lake.zip).

## Результаты эксперимента

| Слой | Записи |
|---|---:|
| Bronze | 4963 |
| Silver | 488 |
| Gold | 1831 |

Все частоты стеков и 37 контрольных медиан при исходном правиле совпали с ДЗ № 3. После снижения порога с 30 до 10 зарплат число опубликованных медиан увеличилось с 3 до 19. Входной CSV не содержит признака gross/net. В отчёте указано допущение о расчёте НДФЛ.

## Проверка готового архива

В каталоге проекта выполнить (Python 3.11 или новее):

```powershell
python -m pip install "pyiceberg[sql-sqlite,pyarrow]==0.12.0"
python verify.py
```

Скрипт распакует архив во временную папку, откроет каталог с PyIceberg, прочитает Silver и обе версии Gold, сравнит витрину с CSV. В архиве сохранены Parquet, JSON-метаданные, Avro-манифесты и метка hw3.

## Повторный запуск расчёта

Требуется Docker Desktop в режиме Linux-контейнеров. Используется тот же исходный файл hh_it_ai_analysis.csv, что и в ДЗ № 3 и № 5. Поместить его в корень проекта как input.csv. SHA-256 исходника проверяется в lab.py.

Хранилище lake создаётся при запуске. Для повторного запуска в уже использованной папке предварительно переименовать существующий каталог lake, чтобы сохранить предыдущий эксперимент.

```powershell
Invoke-WebRequest -Uri 'https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.9.2/iceberg-spark-runtime-3.5_2.12-1.9.2.jar' -OutFile iceberg.jar
Invoke-WebRequest -Uri 'https://repo.maven.apache.org/maven2/org/xerial/sqlite-jdbc/3.49.1.0/sqlite-jdbc-3.49.1.0.jar' -OutFile sqlite.jar
docker run --rm --user 0:0 -v "$($PWD.Path):/work" -w /work --entrypoint /opt/spark/bin/spark-submit apache/spark:3.5.5-python3 --master 'local[2]' --driver-memory 1g --jars /work/iceberg.jar,/work/sqlite.jar --py-files /work/skills.py /work/lab.py
python pack.py
python verify.py
```

Снимки при повторном запуске получат новые идентификаторы. Контрольные CSV из ДЗ № 3 расположены в reference/. Файл rates.xml содержит курсы ЦБ для 28.06.2026.

В lab.py выполняется обработка Bronze → Silver → Gold с записью в Iceberg через Spark SQL. pack.py сохраняет каталог и все файлы Silver/Gold в архив. Локальный Bronze и исходный CSV хранятся отдельно.

