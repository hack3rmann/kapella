# Развёртывание Kapella с SSH

Мастер и воркеры используют встроенный в Kapella транспорт на базе `russh`. Разрешите входящие подключения к TCP-порту 4700 на мастере. Источником доверия служат публичные ключи, которыми администраторы обмениваются по доверенному каналу. Имена в реестре мастера отображаются в `kapella status`.

## Мастер

Соберите `cargo build --locked --release` на совместимом Linux. Начните настройку командой `sudo /путь/к/kapella master init > master.pub`. Она создаёт ключ Ed25519 в `/etc/kapella/host.key` и каталог реестра. Повторный запуск выводит тот же публичный ключ. Закрытый ключ хранится с режимом 0600 под root и передаётся службе через systemd LoadCredential. Публичный файл master.pub нужен каждому воркеру. Проверьте права: каталоги /etc/kapella и /etc/kapella/workers принадлежат root, а пользователь kapellmeister может читать реестр и проходить через оба каталога (обычно режим 0755).

* **Мастер.** Установите kapella и kapellmeister в /usr/local/bin, sysusers.d/kapellmeister.conf в /etc/sysusers.d и systemd/kapellmeister.service в /etc/systemd/system. Выполните `systemd-sysusers /etc/sysusers.d/kapellmeister.conf`. Подготовьте общий каталог заданий командами ниже. Для абсолютных путей датасета unit задаёт `KAPELLA_DATASET_ROOT=/mnt/GraphicsData`. Службе нужен доступ на чтение к входным файлам. Добавьте доверенных операторов в kapella-operators. Новое членство применяется при следующем входе. После `systemctl daemon-reload` выполните `systemctl enable --now kapellmeister`.

```bash
sudo install -d -o root -g kapella-operators -m 3770 /srv/kapella/jobs
sudo setfacl -m d:u::rwx,d:u:kapellmeister:rwx,d:g::r-x,d:m::rwx,d:o::--- /srv/kapella/jobs
```

Команда `setfacl` входит в пакет `acl`. Оператор создаёт каталог задания обычным `mkdir`. Setgid наследует группу, а ACL даёт мастеру доступ к новым каталогам. Для существующего каталога, доступного только на чтение, администратор может заранее создать в нём `results` с владельцем `kapellmeister:kapella-operators` и правами 0750. При `start` и `add` мастер проверяет возможность записи перед добавлением файлов в очередь.

* **Оператор.** Запустите `kapella start /srv/kapella/jobs/mvp-text-based`, затем `kapella status`. CLI сначала подключается к личному сокету, а при его отсутствии — к /run/kapella/ipc.sock. Чтобы выбрать конкретный экземпляр, укажите `--socket PATH`. Архивы и команды идут по разным каналам одного SSH-соединения. Локальный CLI использует групповые права Unix-сокета. Для диагностики используйте `journalctl -u kapellmeister` на мастере и `journalctl -u musikant -u 'kapella-runner@*'` на воркере.

## Добавление воркера на новую машину

Инструкция подходит для рабочего компьютера с Ubuntu 24.04 или 26.04 (amd64). У администратора узнайте адрес мастера с портом (обычно 4700) и получите публичный ключ мастера `master.pub` по доверенному каналу.

**На рабочем компьютере.** Скачайте [пакет воркера 0.1.0-8](https://github.com/hack3rmann/kapella/releases/download/v0.1.0-pre.8/kapella-worker_0.1.0-8_amd64.deb). Откройте терминал в каталоге со скачанным файлом и выполните:

```bash
sudo apt install ./kapella-worker_0.1.0-8_amd64.deb
read -rp 'Адрес мастера (IP:порт): ' MASTER_ADDR
sudo kapella worker init --master "$MASTER_ADDR" > worker.pub
```

Отправьте `worker.pub` администратору и укажите желаемое имя компьютера. Закрытый ключ остаётся на компьютере.

**На мастере, от имени администратора.** Зарегистрируйте полученный ключ под свободным именем:

```bash
read -rp 'Имя воркера: ' WORKER_NAME
sudo kapella worker authorize --name "$WORKER_NAME" --key worker.pub
```

Передайте владельцу компьютера действующий `master.pub`. Один и тот же публичный ключ мастера подходит всем воркерам.

**Снова на рабочем компьютере.** Для inverse-CAD сначала [настройте доступ к gml_private](#для-inverse-cad-настройте-чтение-gml_private). Из каталога с полученным `master.pub` выполните:

```bash
sudo kapella worker activate --host-key master.pub
systemctl is-enabled musikant.service
systemctl is-active musikant.service kapella-runner.socket
```

Ожидаемый вывод — `enabled`, `active`, `active`. На мастере администратор проверяет `kapella status`: свободный подключённый компьютер получит состояние `idle`.

Чтобы освобождать компьютер для своей работы, выполните `sudo kapella worker suspend 12h`. Текущая задача вернётся в очередь. Через 12 часов компьютер возобновит работу автоматически, для досрочного возврата выполните `sudo kapella worker resume`. Чтобы управлять паузой без sudo, добавьте доверенного пользователя в группу командой `sudo usermod -aG kapella-operators "$(id -un)"` и войдите в систему заново.

**Сборка пакета.** На Ubuntu 24.04 amd64 установите Rust версии из `workspace.package.rust-version` и инструменты сборки (`sudo apt install build-essential dpkg-dev python3 cmake pkg-config`). Из корня репозитория запустите `./scripts/build-worker-deb`. Готовый файл появится в `target/debian/`. Для повторного выпуска той же версии увеличьте `DEBIAN_REVISION` (по умолчанию 8). Для обновления установите новый файл через `apt install` и перезапустите `musikant.service` в окне обслуживания. Пакет сохраняет ключи, настройки и состояние.

**Переход с ручной установки.** Дождитесь свободного воркера. Сохраните локальные настройки и проверьте `systemctl cat musikant.service`. Остановите `musikant.service` и `kapella-runner.socket`, установите пакет. Перенесите в резервный каталог старые копии четырёх юнитов из `/etc/systemd/system`, бинарники `kapella` и `musikant` из `/usr/local/bin` и копии правил sysusers, tmpfiles и polkit из раздела ручной установки. Перенесите нужные локальные изменения в systemd drop-in. Сохраните `/etc/kapella` и каталоги состояния служб. Выполните `sudo systemctl daemon-reload` и `sudo systemctl reenable --now musikant.service`. Проверьте `systemctl show -p FragmentPath musikant.service`, `command -v kapella` и регистрацию на мастере.

### Ручная установка программ и служб на воркере

Понадобятся Linux с systemd и polkit, Bash, доступ к мастеру по TCP 4700 и синхронизированные часы. На машине сборки из корня **той же версии Kapella, что и на мастере**, выполните `cargo build --release --locked -p kapella -p musikant` для архитектуры и версии Linux воркера. Перенесите на воркер `target/release/{kapella,musikant}` и каталог `deploy/`, сохранив структуру. Команды ниже выполняются на воркере из каталога с этими файлами.

```bash
sudo install -m 0755 target/release/{kapella,musikant} /usr/local/bin/
sudo install -D -m 0644 deploy/sysusers.d/musikant.conf /etc/sysusers.d/musikant.conf
sudo systemd-sysusers /etc/sysusers.d/musikant.conf
sudo install -D -m 0644 deploy/tmpfiles.d/kapella-worker.conf /etc/tmpfiles.d/kapella-worker.conf
sudo systemd-tmpfiles --create /etc/tmpfiles.d/kapella-worker.conf
sudo install -D -m 0644 deploy/polkit-1/rules.d/60-kapella-runner.rules \
    /etc/polkit-1/rules.d/60-kapella-runner.rules
sudo install -m 0644 deploy/systemd/{musikant.service,kapella-runner.socket,kapella-runner@.service,kapella-work.slice} /etc/systemd/system/
sudo systemctl daemon-reload


```

Затем выполните регистрацию по инструкции выше.

### Для inverse-CAD настройте чтение gml_private

Выполните этот шаг до подключения воркера к очереди inverse-CAD. Для заданий без приватного репозитория переходите к активации. На Ubuntu инструменты для текущей CPU-сборки устанавливаются командой `sudo apt-get install git openssh-client ca-certificates cmake build-essential`.

Создайте отдельный SSH-ключ GitHub от имени исполнителя заданий. Команды рассчитаны на новый узел; если пара уже существует, используйте её публичную часть.

```bash
sudo install -d -m 0700 -o kapella-job -g kapella-job /var/lib/kapella-job /var/lib/kapella-job/.ssh
sudo -u kapella-job -H ssh-keygen -t ed25519 -N '' \
    -C "kapella-gml_private@$(hostname -s)" -f /var/lib/kapella-job/.ssh/id_ed25519
sudo -u kapella-job cat /var/lib/kapella-job/.ssh/id_ed25519.pub
```

Администратор репозитория выбирает **Add deploy key**, указывает имя узла и вставляет всю строку из `.pub`. Флажок **Allow write access** оставьте снятым. Этот раздел находится в Settings → Deploy keys нужного репозитория.

Проверьте доступ на воркере именно под `kapella-job`. При первом подключении SSH покажет отпечаток ключа хоста GitHub. Сверьте его с опубликованным ED25519 и подтвердите совпадение. Команда должна вывести хеш коммита и `refs/heads/main`. [Отпечатки SSH-ключей GitHub](https://docs.github.com/en/authentication/keeping-your-account-and-data-secure/githubs-ssh-key-fingerprints)

```bash
printf 'SSH URL репозитория: '
read -r repo_url
sudo -u kapella-job -H env GIT_SSH_COMMAND='ssh -o HostKeyAlgorithms=ssh-ed25519 -o StrictHostKeyChecking=ask' \
    git ls-remote --exit-code "${repo_url:?}" refs/heads/main
```

При первой модели setup скачает исходники и подмодули, затем соберёт `icad_opt`. Поэтому воркеру также нужен исходящий HTTPS-доступ к публичным подмодулям.

### Проверка службы

**На воркере** запустите транспорт. Как только он подключится, мастер сможет выдать ему элемент активного задания.

```bash
sudo systemctl enable --now musikant.service
systemctl is-enabled musikant.service
systemctl is-active musikant.service kapella-runner.socket
```

Ожидайте `enabled` и два ответа `active`. Служба `musikant` запускается после перезагрузки и перезапускается при выходе процесса. Экземпляр `kapella-runner@…` создаётся через сокет автоматически.

**На мастере** выполните `kapella status` и найдите в массиве `workers` объект с `"name": "worker-a"`. Состояние `idle` означает готовность принимать работу, `busy` — узел уже получил модель. На свободном узле можно проверить управление: на воркере выполните `kapella worker suspend 1m`, проверьте на мастере `state: "suspended"` и `suspended_until`, затем выполните `kapella worker resume --worker worker-a` на мастере.

| Симптом | Что проверить |
|---|---|
| Служба активна, но узла нет в `workers` | Посмотрите `sudo journalctl -b -u musikant.service -n 50` на воркере и журнал `kapellmeister.service` на мастере. Проверьте адрес, порт 4700, закреплённый ключ мастера и запись воркера в /etc/kapella/workers. |
| Узел подключился, но setup упал | На воркере посмотрите `sudo journalctl -b -u 'kapella-runner@*.service' -n 100`. При ошибке Git повторите проверку из раздела про inverse-CAD под `kapella-job`. |
| Локальный `suspend` сообщает об отказе в доступе | В новом сеансе оператора проверьте `id -Gn` и `ls -l /run/kapella-worker/worker.sock`. Сокет должен принадлежать `musikant:kapella-operators` и иметь режим `0660`. |

### Управление рабочим компьютером

На рабочем компьютере команда `kapella worker suspend 12h` останавливает runner и возвращает его модель в очередь. Без аргумента пауза длится 12 часов. Доступны составные длительности, например `1h30m`. Чтобы вернуться раньше, выполните `kapella worker resume`.

На мастере добавьте `--worker worker-a` к любой из этих команд. Имя узла и срок подтверждённой паузы доступны в `kapella status`. Ответ `confirmed` означает, что воркер применил команду. Ответ `queued` означает, что она сохранена и ожидает подтверждения. Более поздняя локальная или удалённая команда заменяет предыдущую. Для согласования команд при обрыве связи часы мастера и рабочих компьютеров должны быть синхронизированы.

## Отзыв и замена ключей

Для отзыва перенесите файл `/etc/kapella/workers/<имя>.pub` из реестра в закрытый каталог администратора. Новые соединения проверяются по актуальному реестру. Чтобы закрыть уже открытое соединение, перезапустите мастер; это разорвёт соединения всех воркеров и вернёт незавершённые элементы в очередь. При плановой ротации дождитесь пустой очереди.

Для замены ключа воркера остановите его службу, переместите старый `/etc/kapella/worker.key` в резервный каталог root, повторите init, отзовите старую регистрацию, зарегистрируйте новый ключ и запустите службу. Для замены ключа мастера остановите службы, сохраните старый host.key и сгенерируйте новый через master init. На воркерах переместите прежний master.pub в резервный каталог, сверьте новый ключ по доверенному каналу и повторите activate после запуска мастера.

## Переход с mTLS и откат

Дождитесь, пока в массиве `runs` команды `kapella status` не останется записей с `state: "active"`, зафиксируйте состояния паузы. Остановите мастер и транспортные службы. Сохраните бинарники, systemd-юниты с drop-in, /etc/kapella и согласованную копию SQLite после остановки. Резервные копии ключей храните с доступом только для root. Установите новые бинарники и юниты, выполните daemon-reload. Создайте ключ мастера, запустите мастер и зарегистрируйте воркеры под их прежними именами. Сохраняйте каталоги состояния служб, существующий датасет и ключи Git. Сначала проверьте отдельное небольшое задание на каждом воркере.

Для отката остановите обновлённые службы, восстановите прежние бинарники, конфигурацию и юниты, выполните daemon-reload и запустите службы. Формат базы очереди при смене транспорта сохраняется. Проверьте очередь, состояния воркеров и результаты на мастере.

## Переход на встроенную команду setup

Перед обновлением завершите задание на прежней версии и проверьте `kapella status`: очередь должна быть пуста. Остановите мастер и воркеры и обновите их в одном окне. При старте мастер обновит схему SQLite. Сохраните согласованную копию базы до запуска новой версии для отката.

В каждом используемом Kapella.toml замените путь в `[env].setup` содержимым скрипта. Настройки из `[env].variables` перенесите в соответствующие Bash-команды. При первом запуске воркер пересоздаст кеш окружения по новому отпечатку.

При переходе на версию с несколькими запусками обновите CLI, мастер, транспорт и runner воркеров в одном окне при пустой очереди. Пакет `0.1.0-7` использует предыдущий протокол выдачи задач. Для проверки пустой очереди на этой версии смотрите верхнеуровневые `pending` и `leased`.
