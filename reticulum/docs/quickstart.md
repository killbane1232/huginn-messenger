# Запуск RNS fork

Нужен Python 3.11+ на Linux/macOS. В корне `huginn-reticulum`:

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[test]'
```

В отдельных fork-репозиториях устанавливается `./reticulum` вместо `.`.
Пакет `muninn-rns` устанавливает серверную команду, `huginn-core-rns` — клиентскую.
Используйте разные virtualenv для двух пакетов: они содержат один shared runtime.

```bash
mkdir -p var/muninn/rns var/alice/rns var/bob/rns
cp examples/server.conf var/muninn/rns/config
cp examples/client.conf var/alice/rns/config
cp examples/client.conf var/bob/rns/config
muninn-rns --state var/muninn init > var/muninn.json
huginn-core --state var/alice init --name Alice > var/alice.json
huginn-core --state var/bob init --name Bob > var/bob.json
huginn-core --state var/alice import-contact var/bob.json
huginn-core --state var/bob import-contact var/alice.json
```

Три терминала, в каждом активируйте venv:

```bash
muninn-rns --state var/muninn run
huginn-core --state var/alice run --relay var/muninn.json
huginn-core --state var/bob run --relay var/muninn.json
```

В другом терминале отправьте сообщение. Account ID берётся из подписанной
карточки, а не из имени пользователя:

```bash
bob_id=$(python -c 'import json; print(json.load(open("var/bob.json"))["body"]["account_id"])')
huginn-core --state var/alice send --to "$bob_id" --text 'Привет через RNS'
huginn-core --state var/alice outbox
huginn-core --state var/bob history
```

Для offline остановите процесс Bob, отправьте сообщение, дождитесь
`relay_accepted` в истории Alice и запустите Bob. Для файла до 64 KiB используйте
`send --to "$bob_id" --file path`; сохранение у получателя:
`export-file EVENT_UUID output-path` (существующий файл не заменяется).

Для нескольких серверов экспортируйте каждый `muninn-rns ... init` в свой JSON,
передайте соседей через повторяющийся `--peer`, а клиенту известные хранилища
через повторяющийся `--relay`. Сетевую связность задайте в RNS config отдельно.
Примеры кольца A—B—C находятся в `examples/lab`; это именно конфигурации RNS,
не адреса почтовых сервисов.

Приватные ключи и SQLite хранятся в state directory. Сохраните этот каталог:
новый пустой каталог создаёт новый аккаунт. Не запускайте одну identity в
нескольких каталогах/процессах одновременно. Отдельные state directories
изолируют fork от действующего Go-мессенджера.
