# Обновление Git-проекта и сборка CMake

Пример рассчитан на локальный мастер и воркеры с Git, CMake и компилятором C. Запустите из каталога примера. Каждому воркеру нужен доступ на чтение к репозиторию из `REPO_URL`.

```bash
set -e
repo=/tmp/kapella-demo-upstream
mkdir "$repo" && cp source/{CMakeLists.txt,main.c} "$repo/"
git -C "$repo" init -b main
git -C "$repo" add CMakeLists.txt main.c
git -C "$repo" -c user.name=Demo -c user.email=demo@localhost commit -m v1
kapella start "$PWD"
```

После окончания задания в `results/a/report.txt` будет `v1 alpha`. При повторном запуске каждый участвующий воркер проверит ветку перед первой моделью. Если ветка обновилась, setup подтянет коммит и использует существующий каталог `build/`.

```bash
sed -i 's/v1 %s/v2 %s/' "$repo/main.c"
git -C "$repo" -c user.name=Demo -c user.email=demo@localhost commit -am v2
kapella start "$PWD"
```

Теперь результат — `v2 alpha`. Чтобы принудительно выполнить setup в следующем запуске, используйте:

```bash
kapella env rebuild mesh-tool
kapella start "$PWD"
```

В примере ошибка `git fetch` вызывает setup, где ошибка обновления Git завершает задачу с диагностикой. Между моделями одного запуска ветка повторно не проверяется.
