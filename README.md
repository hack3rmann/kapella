# Kapella

Kapella runs a Bash command on each file in a dataset and collects the outputs. The coordinator (`kapellmeister`) keeps the queue in SQLite. Workers (`musikant`) each fetch one input at a time, run the command, and send the declared output files back to the coordinator.

## Quick start

Kapella uses mutual TLS between the coordinator and each worker. For a new cluster, follow the [coordinator and CA setup](deploy/README.md). To connect a workstation to the existing cluster, follow [Добавление воркера на новую машину](deploy/README.md#добавление-воркера-на-новую-машину).

Once the worker appears in `kapella status`, run the installed text example on the coordinator from an operator account:

```bash
kapella start /srv/kapella/jobs/mvp-text-based
kapella status
```

On a fresh database the ten inputs produce ten completed items. For example, compare the first input and output on the coordinator:

```bash
cd /srv/kapella/jobs/mvp-text-based
cmp data/a.txt results/a/output.txt
```

## Defining a job

Create a directory on the coordinator with a `Kapella.toml` manifest, a setup script, and your inputs. This manifest counts the words in each text file:

```toml
id = "word-count"

[env]
id = "text-tools"
setup = "setup.bash"

[job]
dataset = ["data/*.txt"]
command = 'wc -w < "$KAPELLA_ITEM" > count.txt'
outputs = ["count.txt"]
```

For this example, `setup.bash` can contain just `:` (a Bash no-op). If your command needs extra tools, install them in that script. It runs in the worker's environment directory, which the job command can access through `$KAPELLA_ENV`. Each worker reuses the environment across items and rebuilds it when the setup script changes.

Place a file such as `data/sample.txt` in the job directory and submit the directory with `kapella start /absolute/path/to/job`. Each matching file gets its own working directory on the worker. `$KAPELLA_ITEM` points to the local input, and `outputs` lists the files to return. For `data/sample.txt`, the coordinator saves the count to `results/sample/count.txt` inside the job directory.

[Установка с mTLS и выделенными пользователями](deploy/README.md)

Dataset patterns can also be absolute paths on the coordinator, both in `Kapella.toml` and with `kapella add`. Result directories mirror paths below the literal directory prefix of each pattern, removing the last extension. For example, `/datasets/**/*.off` maps `/datasets/group/176.off` to `results/group/176/`. Two different inputs in one job must have distinct result directories. The system service allows external inputs under `KAPELLA_DATASET_ROOT`.

[Пример задания inverse_CAD для STL и OBJ](docs/examples/inverse-cad/README.md)

`kapella status` includes a sorted `workers` array with each known worker’s name, last IP and state (`idle`, `busy` or `offline`). Busy workers include `job_id`, `item_id`, the input `path` and `elapsed_secs` since assignment. Queue counts span all jobs.

### Обновление окружения

Опциональная Bash-команда `[env].rerun_if` проверяется на каждом воркере перед его первой моделью в каждом `kapella start`. Код 0 запускает setup, другой код завершения оставляет готовое окружение в работе. Для безусловного обновления раз за запуск задайте `rerun_if = "true"`. Обе команды выполняются в каталоге окружения с `KAPELLA_ENV` и переменными из `[env].variables`.

`kapella env rebuild <env-id>` помечает ранее зарегистрированное окружение для пересборки. При следующем запуске с этим ID каждый участвующий воркер выполнит setup перед обработкой модели, в том числе после офлайн-периода. Текущий запуск и `kapella add` используют уже зафиксированные настройки. Условная и ручная пересборка сохраняют рабочую копию и каталог сборки. Изменение setup или файлов watch по-прежнему очищает старое окружение.

Перед использованием этих возможностей обновите CLI, мастер и воркеры. [Пример с локальным Git и CMake](docs/examples/git-cmake/README.md)

### Приостановка воркера

На рабочем компьютере выполните `kapella worker suspend 12h`, на мастере — `kapella worker suspend 12h --worker worker-a`. Воркер освободит компьютер, а прерванная модель вернётся в очередь. Для досрочного возврата используйте `kapella worker resume` с тем же выбором узла. Срок паузы виден в `kapella status`. [Настройка прав и команды управления](deploy/README.md#управление-рабочим-компьютером)
