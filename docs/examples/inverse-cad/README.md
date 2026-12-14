# Запуск inverse_CAD через Kapella

На машине с `kapellmeister` задание установлено в `/srv/kapella/jobs/inverse-cad`. Мастер читает входные модели прямо из `/mnt/GraphicsData`. Каждый воркер получает одну модель по сети и выполняет для неё `icad_opt run`.

## Выбор моделей и запуск

Перед запуском проверьте поле `dataset` в установленном манифесте. От него зависит, сколько моделей попадёт в очередь.

```bash
cd /srv/kapella/jobs/inverse-cad
grep '^dataset' Kapella.toml
```

Для обработки набора InverseCSG укажите шаблон:

```toml
dataset = ["/mnt/GraphicsData/datasets/InverseCSG_mesh/*.off"]
```

Для пробного расчёта одной модели замените эту строку в разделе `[job]`:

```toml
dataset = ["/mnt/GraphicsData/models/Crankcase.obj"]
```

Для набора из OFF, OBJ и STL можно указать несколько абсолютных шаблонов. Служба мастера разрешает внешние входные файлы под `KAPELLA_DATASET_ROOT=/mnt/GraphicsData`.

Запустите задание на машине с `kapellmeister` и проверьте состояние очереди:

```bash
kapella start /srv/kapella/jobs/inverse-cad
kapella status
```

## Результаты

Мастер сохраняет результаты относительно каталога перед первым шаблоном в пути. Для одиночной модели каталогом отсчёта служит её родительский каталог. Например, для `/mnt/GraphicsData/models/Crankcase.obj` проверьте:

```bash
ls /srv/kapella/jobs/inverse-cad/results/Crankcase/
```

В каталоге будут `res.csg`, `metrics.csv`, `generations.csv`, `postprocess.csv` и `log.txt`. Команда проверяет код выхода оптимизатора и строку `status,ok` в `metrics.csv`. При ошибке диагностика попадает в stderr задачи. Общую таблицу по образцу `bench` можно собрать из файлов `metrics.csv`, развернув пары «имя, значение» в одну строку на модель.

## Обновление оптимизатора

Перед первой моделью каждого запуска воркер обновляет ветку `main` и подмодули `gml_private`, затем собирает цель `icad_opt` в Release с выключенным Vulkan. Рабочая копия и каталог `build_release` хранятся в `$KAPELLA_ENV`. Сборка инкрементальная, по умолчанию в два потока. Для изменения числа потоков задайте `CMAKE_BUILD_PARALLEL_LEVEL` в Bash-команде `[env].setup`.

Пользователю службы `kapella-job` нужен доступ на чтение к `GML_REPO_URL` и подмодулям. Перед запуском подставьте в `GML_REPO_URL` SSH URL своего репозитория. Для него настройте проверку ключа хоста и read-only доступ для пользователя службы. В `GML_REPO_URL` можно также указать доступное воркеру Git-зеркало с веткой `main`.

Каждая модель получает собственную доступную для записи копию `config/v7_3.blk` из обновлённого репозитория и запускается с `--metrics full`.
