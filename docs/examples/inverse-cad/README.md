# Запуск inverse_CAD через Kapella

На машине с `kapellmeister` задание установлено в `/srv/kapella/jobs/inverse-cad`. Мастер читает входные модели прямо из `/mnt/GraphicsData`. Каждый воркер получает одну модель по сети и выполняет для неё `icad_opt run`.

## Выбор моделей и запуск

Перед запуском проверьте поле `dataset` в установленном манифесте. От него зависит, сколько моделей попадёт в очередь.

```bash
cd /srv/kapella/jobs/inverse-cad
grep '^dataset' Kapella.toml
```

На мастере задан шаблон для всех файлов с расширением `.obj` в каталоге `models` и его подкаталогах:

```toml
dataset = ["/mnt/GraphicsData/models/**/*.obj"]
```

Для пробного расчёта одной модели замените эту строку в разделе `[job]`:

```toml
dataset = ["/mnt/GraphicsData/models/Crankcase.obj"]
```

Для набора из OBJ и STL можно указать несколько абсолютных шаблонов. Служба мастера разрешает внешние входные файлы под `KAPELLA_DATASET_ROOT=/mnt/GraphicsData`.

Запустите задание на машине с `kapellmeister` и проверьте состояние очереди:

```bash
kapella start /srv/kapella/jobs/inverse-cad
kapella status
```

## Результаты

Мастер сохраняет результаты каждой модели под `results/absolute/`, повторяя полный путь к исходному файлу. Например, после успешного расчёта `Crankcase.obj` проверьте:

```bash
ls /srv/kapella/jobs/inverse-cad/results/absolute/mnt/GraphicsData/models/Crankcase.obj/out/
```

В каталоге будут `res.csg`, `metrics.csv`, `generations.csv`, `postprocess.csv` и `log.txt`. Команда проверяет код выхода оптимизатора и строку `status,ok` в `metrics.csv`. При ошибке диагностика попадает в stderr задачи. Общую таблицу по образцу `bench` можно собрать из файлов `metrics.csv`, развернув пары «имя, значение» в одну строку на модель.

## Параметры оптимизатора

Пример использует CPU-сборку `icad_opt` ревизии `9a33457b`, параметры из архивного `inverseCSG_7_3/config.blk` и флаг `--metrics full`. Чтобы изменить параметры, отредактируйте содержимое `config.blk` в `setup.bash`. При следующем запуске Kapella учтёт изменение скрипта и обновит окружение на воркерах.
