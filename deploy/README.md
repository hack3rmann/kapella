# Запуск кластера с mTLS

Используется один частный CA кластера. Воркеры принимают задания только после проверки серверного сертификата для IP из `--master`. Мастер допускает клиентские сертификаты от этого CA. Сертификат воркера даёт доступ к данным назначенных ему задач. Выпускайте отдельный ключ на каждом узле и используйте CA только для Kapella.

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

Команды установки выполняет администратор на согласованных узлах. Сборка для Linux: `cargo build --release --locked`. Обновляйте обе стороны транспорта в одно окно обслуживания.

* **Мастер.** Установите kapella и kapellmeister в /usr/local/bin, sysusers.d/kapellmeister.conf в /etc/sysusers.d и systemd/kapellmeister.service в /etc/systemd/system. Выполните `systemd-sysusers /etc/sysusers.d/kapellmeister.conf`. Создайте /srv/kapella/jobs с владельцем root:kapella-operators и режимом 0750. Размещайте там каталоги заданий. Для абсолютных путей датасета unit задаёт `KAPELLA_DATASET_ROOT=/mnt/GraphicsData`. Укажите корень ваших данных и дайте службе доступ на чтение. Дайте мастеру права чтения и обхода каталогов, а для каждого задания заранее создайте каталог results с правом записи для kapellmeister. Например, для установленного примера используйте `install -d -o kapellmeister -g kapella-operators -m 0750 /srv/kapella/jobs/mvp-text-based/results`. Добавьте доверенных операторов в kapella-operators. Новое членство применяется при следующем входе. После `systemctl daemon-reload` выполните `systemctl enable --now kapellmeister`.
* **Воркер.** Установите musikant в /usr/local/bin, sysusers.d/musikant.conf в /etc/sysusers.d и три unit-файла musikant.service, kapella-runner.socket, kapella-runner@.service в /etc/systemd/system. Выполните `systemd-sysusers /etc/sysusers.d/musikant.conf`. Запишите `KAPELLA_MASTER=<IP-мастера>:4700` в /etc/kapella/musikant.env. После `systemctl daemon-reload` выполните `systemctl enable --now musikant`. Systemd запустит runner от kapella-job при подключении транспорта к Unix-сокету. Задания одного воркера разделяют UID и кеш env.
* **Оператор.** Запустите `kapella start /srv/kapella/jobs/mvp-text-based`, затем `kapella status`. CLI сначала подключается к личному сокету, а при его отсутствии — к /run/kapella/ipc.sock. Чтобы выбрать конкретный экземпляр, укажите `--socket PATH`. Архивы и команды идут через TLS. Локальный CLI использует групповые права Unix-сокета. Для диагностики используйте `journalctl -u kapellmeister` на мастере и `journalctl -u musikant -u 'kapella-runner@*'` на воркере.
