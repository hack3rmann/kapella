# Запуск кластера с mTLS

Используется один частный CA кластера. Воркеры принимают задания только после проверки серверного сертификата для IP из `--master`. Мастер допускает клиентские сертификаты от этого CA. Сертификат воркера даёт доступ к данным назначенных ему задач. Выпускайте отдельный ключ на каждом узле и используйте CA только для Kapella.

Для подключения машины к уже работающему кластеру откройте [инструкцию по добавлению воркера](#добавление-воркера-на-новую-машину).

## Выпуск

На машине администратора создайте CA один раз. OpenSSL запросит пароль для его ключа.

```sh
umask 077
openssl req -x509 -newkey rsa:3072 -sha256 -days 3650 -keyout ca.key -out ca.pem \
  -subj '/CN=Kapella CA' -addext basicConstraints=critical,CA:TRUE \
  -addext keyUsage=critical,keyCertSign,cRLSign
```

На каждом сервере в закрытом каталоге создайте свой ключ и запрос. Передайте администратору только CSR, именованный по узлу.

```sh
umask 077
openssl req -new -newkey rsa:3072 -nodes -keyout tls.key -out node.csr -subj "/CN=$(hostname)"
```

На машине CA проверьте происхождение CSR и подпишите его. Для мастера:

```sh
printf 'IP мастера: '
read -r master_ip
cat > node.ext <<EXT
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=serverAuth
subjectAltName=IP:${master_ip:?}
EXT
openssl x509 -req -in node.csr -CA ca.pem -CAkey ca.key -CAcreateserial \
  -sha256 -days 90 -extfile node.ext -out tls.pem
```

Для каждого воркера повторите подписание его собственного CSR со следующим node.ext:

```ini
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=clientAuth
```

Верните на соответствующий узел подписанный tls.pem и публичный ca.pem. Проверьте отпечаток CA по доверенному каналу. Установите их в /etc/kapella с режимом 0644 и локальный tls.key с владельцем root и режимом 0600. Systemd передаёт ключ транспортному процессу через LoadCredential. Ключ CA хранится у администратора. Для ротации выпустите новую пару для узла, замените файлы и перезапустите соответствующую службу после завершения активных задач. При смене CA сначала разверните bundle со старым и новым CA, после смены сертификатов удалите старый CA из bundle и перезапустите службы.

## Службы

По умолчанию `kapellmeister` читает сертификат CA из `/etc/kapella/ca.pem` и сертификат узла из `/etc/kapella/tls.pem`. Для других путей используйте `--tls-ca` и `--tls-cert`. Путь к закрытому ключу задаётся через `--tls-key`. При запуске службы systemd читает исходный ключ по директиве `LoadCredential=tls.key:/etc/kapella/tls.key` и подставляет в `%d/tls.key` путь к доступной службе копии. Эта копия существует на время работы службы.

Команды установки выполняет администратор на согласованных узлах. Сборка для Linux: `cargo build --release --locked`. Обновляйте обе стороны транспорта в одно окно обслуживания.

* **Мастер.** Установите kapella и kapellmeister в /usr/local/bin, sysusers.d/kapellmeister.conf в /etc/sysusers.d и systemd/kapellmeister.service в /etc/systemd/system. Выполните `systemd-sysusers /etc/sysusers.d/kapellmeister.conf`. Создайте /srv/kapella/jobs с владельцем root:kapella-operators и режимом 0750. Размещайте там каталоги заданий. Для абсолютных путей датасета unit задаёт `KAPELLA_DATASET_ROOT=/mnt/GraphicsData`. Укажите корень ваших данных и дайте службе доступ на чтение. Дайте мастеру права чтения и обхода каталогов, а для каждого задания заранее создайте каталог results с правом записи для kapellmeister. Например, для установленного примера используйте `install -d -o kapellmeister -g kapella-operators -m 0750 /srv/kapella/jobs/mvp-text-based/results`. Добавьте доверенных операторов в kapella-operators. Новое членство применяется при следующем входе. После `systemctl daemon-reload` выполните `systemctl enable --now kapellmeister`.
* **Оператор.** Запустите `kapella start /srv/kapella/jobs/mvp-text-based`, затем `kapella status`. CLI сначала подключается к личному сокету, а при его отсутствии — к /run/kapella/ipc.sock. Чтобы выбрать конкретный экземпляр, укажите `--socket PATH`. Архивы и команды идут через TLS. Локальный CLI использует групповые права Unix-сокета. Для диагностики используйте `journalctl -u kapellmeister` на мастере и `journalctl -u musikant -u 'kapella-runner@*'` на воркере.

## Добавление воркера на новую машину

В примере новый компьютер называется `worker-a`. Подставьте имя своего узла и запросите у администратора IP мастера. Оно должно быть уникальным в кластере: мастер берёт его из поля CN сертификата и использует в `kapella status` и `kapella worker … --worker`. Воркер сам открывает исходящее TCP-соединение к мастеру. После проверки сертификата мастер регистрирует его автоматически.

### Ubuntu 24.04 и 26.04, amd64

Скопируйте на воркер пакет той же версии, что и мастер. Проверьте синхронизацию часов с помощью `timedatectl status`: при расхождении времени только что выданный сертификат может ещё не вступить в силу. Укажите адрес мастера вместе с портом и уникальное имя воркера. Имя попадёт в сертификат и будет видно в `kapella status`.

```bash
sudo apt install ./kapella-worker_*_amd64.deb
read -rp 'IP мастера с портом: ' MASTER_ADDR
read -rp 'Имя воркера: ' WORKER_NAME
sudo kapella worker init --master "$MASTER_ADDR" --name "$WORKER_NAME" > worker.csr
```

Отправьте администратору CA файл `worker.csr`. Ключ остаётся на воркере в `/etc/kapella/tls.key`. При повторном `init` с теми же параметрами используется тот же ключ. Администратор проверяет CN и подписывает запрос с `clientAuth` по инструкции в разделе «Выпуск».

Получите `worker.pem` и `ca.pem`. Сверьте SHA-256 отпечаток CA с администратором по доверенному каналу. Для заданий inverse-CAD настройте доступ к репозиторию по шагу 3 **до активации**.

```bash
openssl x509 -in ca.pem -noout -fingerprint -sha256
sudo kapella worker activate --cert worker.pem --ca ca.pem
systemctl is-active musikant.service kapella-runner.socket
```

Теперь воркер запускается при загрузке. На мастере проверьте его имя в `kapella status`. Для управления паузой с рабочего стола добавьте пользователя в группу командой `sudo usermod -aG kapella-operators "$(id -un)"`. После следующего входа ему доступны `kapella worker suspend 12h` и `kapella worker resume`.

**Сборка пакета.** На Ubuntu 24.04 amd64 установите Rust версии из `workspace.package.rust-version` и инструменты сборки (`sudo apt install build-essential dpkg-dev python3 cmake pkg-config`). Из корня репозитория запустите `./scripts/build-worker-deb`. Готовый файл появится в `target/debian/`. Для повторного выпуска той же версии увеличьте `DEBIAN_REVISION` (по умолчанию 1). Для обновления установите новый файл через `apt install` и перезапустите `musikant.service` в окне обслуживания. Пакет сохраняет ключи, настройки и состояние.

**Переход с ручной установки.** Дождитесь свободного воркера. Сохраните локальные настройки и проверьте `systemctl cat musikant.service`. Остановите `musikant.service` и `kapella-runner.socket`, установите пакет. Перенесите в резервный каталог старые копии четырёх юнитов из `/etc/systemd/system`, бинарники `kapella` и `musikant` из `/usr/local/bin` и копии правил sysusers, tmpfiles и polkit из шага 1. Перенесите нужные локальные изменения в systemd drop-in. Сохраните `/etc/kapella` и каталоги состояния служб. Выполните `sudo systemctl daemon-reload` и `sudo systemctl reenable --now musikant.service`. Проверьте `systemctl show -p FragmentPath musikant.service`, `command -v kapella` и регистрацию на мастере. Действующие сертификаты можно использовать до их плановой ротации.

### 1. Ручная установка программ и служб на воркере

Понадобятся Linux с systemd и polkit, Bash, OpenSSL, доступ к мастеру по TCP 4700 и синхронизированные часы. На машине сборки из корня **той же версии Kapella, что и на мастере**, выполните `cargo build --release --locked -p kapella -p musikant` для архитектуры и версии Linux воркера. Перенесите на воркер `target/release/{kapella,musikant}` и каталог `deploy/`, сохранив структуру. Команды ниже выполняются на воркере из каталога с этими файлами.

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

sudo install -d -m 0755 /etc/kapella
printf 'IP мастера: '
read -r master_ip
printf 'KAPELLA_MASTER=%s:4700\n' "${master_ip:?}" | sudo tee /etc/kapella/musikant.env >/dev/null
```

`musikant` поддерживает связь с мастером, а `kapella-job` выполняет setup и задания. Чтобы владелец рабочего компьютера мог ставить его на паузу без sudo, добавьте его локальную учётную запись в группу операторов. В сеансе этого пользователя выполните `sudo usermod -aG kapella-operators "$(id -un)"`. Новые права действуют со следующего входа.

### 2. Выпустите клиентский сертификат Kapella

**На новом воркере** создайте закрытый ключ и запрос на подпись (CSR). Команда сохраняет ключ под root с закрытыми правами и останавливается, если в этом месте уже есть ключ.

```bash
node=worker-a
sudo sh -ec 'umask 077; test ! -e /etc/kapella/tls.key
    exec openssl req -new -newkey rsa:3072 -nodes -keyout /etc/kapella/tls.key -subj "/CN=$1"' \
    sh "$node" > "$node.csr"
```

**На машине администратора CA** получите от владельца воркера файл `worker-a.csr`. В каталоге с действующими `ca.pem` и `ca.key` проверьте подпись запроса и его CN. Убедитесь, что имя принадлежит этому узлу, затем подпишите запрос для роли клиента.

```bash
node=worker-a
openssl req -in "$node.csr" -noout -verify -subject
openssl x509 -req -in "$node.csr" -CA ca.pem -CAkey ca.key -CAcreateserial \
    -sha256 -days 90 -extfile /dev/stdin -out "$node.pem" <<'EXT'
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=clientAuth
EXT
openssl x509 -in ca.pem -noout -fingerprint -sha256
```

**Обратно на воркер** передайте `worker-a.pem` и публичный `ca.pem`. Сверьте SHA-256 отпечаток CA с администратором по доверенному каналу, затем проверьте и установите сертификаты.

```bash
node=worker-a
openssl x509 -in ca.pem -noout -fingerprint -sha256
openssl verify -purpose sslclient -CAfile ca.pem "$node.pem"
sudo install -m 0644 ca.pem /etc/kapella/ca.pem
sudo install -m 0644 "$node.pem" /etc/kapella/tls.pem
```

Исходный закрытый ключ остаётся в `/etc/kapella/tls.key` на воркере. При запуске systemd сам передаст его службе через `LoadCredential`.

### 3. Для inverse-CAD настройте чтение gml_private

Выполните этот шаг до подключения воркера к очереди inverse-CAD. Для заданий без приватного репозитория переходите к шагу 4. На Ubuntu инструменты для текущей CPU-сборки устанавливаются командой `sudo apt-get install git openssh-client ca-certificates cmake build-essential`.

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

### 4. Включите автозапуск и проверьте регистрацию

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
| Служба активна, но узла нет в `workers` | Посмотрите `sudo journalctl -b -u musikant.service -n 50` на воркере и журнал `kapellmeister.service` на мастере. Проверьте адрес и порт, IP мастера в SAN его сертификата, общий CA, срок действия и `clientAuth` сертификата воркера. |
| Узел подключился, но setup упал | На воркере посмотрите `sudo journalctl -b -u 'kapella-runner@*.service' -n 100`. При ошибке Git повторите проверку из шага 3 под `kapella-job`. |
| Локальный `suspend` сообщает об отказе в доступе | В новом сеансе оператора проверьте `id -Gn` и `ls -l /run/kapella-worker/worker.sock`. Сокет должен принадлежать `musikant:kapella-operators` и иметь режим `0660`. |

### Управление рабочим компьютером

На рабочем компьютере команда `kapella worker suspend 12h` останавливает runner и возвращает его модель в очередь. Без аргумента пауза длится 12 часов. Доступны составные длительности, например `1h30m`. Чтобы вернуться раньше, выполните `kapella worker resume`.

На мастере добавьте `--worker worker-a` к любой из этих команд. Имя узла и срок подтверждённой паузы доступны в `kapella status`. Ответ `confirmed` означает, что воркер применил команду. Ответ `queued` означает, что она сохранена и ожидает подтверждения. Более поздняя локальная или удалённая команда заменяет предыдущую. Для согласования команд при обрыве связи часы мастера и рабочих компьютеров должны быть синхронизированы.
