# Huginn core — HTTP/WebRTC и Reticulum

`main` поддерживает HTTP/WebRTC и нативный Go Reticulum с прежним C ABI.
SQLite, аккаунты, группы, файлы и очереди доставки сохраняются. HTTP URL выбирает
прежний транспорт, `rns://` вместе с `--rns-config` — Reticulum. Стандартные
Docker-сборки и релизы `v*` сохранены; RNS-образ собирается из `Dockerfile.rns`.
Python runtime не нужен; предыдущий прототип остаётся в истории Git.

## Сборка и запуск

Нужен Go 1.27.4 или новее; для shared library также C compiler.

```sh
make build
make library
mkdir -p var/alice
cp examples/rns/client.conf var/alice/config
./dist/huginn-core --username alice --db var/alice/core.db \
  --muninn rns://DESTINATION_FROM_MUNINN \
  --rns-config var/alice/config --peer-flag thick --stdio
```

В client config укажите TCP-адрес доступного RNS узла. `--rns-config` — путь к
**файлу** конфигурации. Identity клиента сохраняется в `<db>.rns/identity`,
RNS config и его путь сохраняются вместе с настройками core. При переходе со
старой Go БД аккаунт и история сохраняются, device peer ID становится RNS hash.
Не запускайте два процесса с одной БД или одним каталогом состояния RNS.

Локальный `--stdio` принимает JSON lines; без него процесс работает как daemon.
Ответы содержат тот же `id`, `result` или `error`. Диагностика пишется в stderr.

```json
{"id":"1","op":"info"}
{"id":"2","op":"peers","text":"bob"}
{"id":"3","op":"send","to":"bob:BASE64_SIGNING_KEY","text":"Привет"}
{"id":"4","op":"history","to":"bob:BASE64_SIGNING_KEY"}
```

Для `send` доступны `files: ["/absolute/path"]` и `ttl` в секундах.
`group-create` принимает `text` (название); `group-invite` — `group` (UID) и `to`.
`groups` возвращает группы. Успешный `send` означает запись в локальную очередь.

Экспорты C ABI сохранены. `messenger_create_with_config` принимает, например:

```json
{"username":"alice","muninn":"rns://DESTINATION_FROM_MUNINN","rns_config":"/absolute/path/config","peer_flag":"thick"}
```

Изменение RNS config требует перезапуска экземпляра core. Flutter UI в этом
репозитории не менялся; интеграцию и упаковку Android следует проверять отдельно.
Linux shared libraries выпускаются CI; `make library` собирает библиотеку для
текущей системы. HTTP Muninn URL явно включает прежний транспорт; смешивать
HTTP и RNS адреса в одном экземпляре нельзя.

## Архитектура

Нативный стек `git.quad4.io/reticulum/Reticulum-Go` закреплён в `go.mod` на
`v1.6.2-0.20261127101334-de8050d9c42b`, с локальным исправлением двойного
TCP reader в `third_party/reticulum-go` (см. `HUGINN.md`). Он встроен в Go-процесс; `rnsd`, Python,
LXMF и sidecar не требуются. Это экспериментальная реализация Reticulum:
проверяйте совместимость с конкретной сетью и интерфейсами перед эксплуатацией.

Сеть использует RNS identity, announce, path discovery, authenticated Links и
request/response Resources. Сервисы: `muninn.api.v1` и `huginn.peer.v1`.
В RNS-режиме нет HTTP-сокета, WebSocket, ICE/STUN/TURN или WebRTC-трафика.
`net/http` остаётся внутренним интерфейсом для существующих обработчиков Muninn.
В одном процессе поддерживается один RNS core (реестры стека глобальные).

Flutter передаёт `replace_existing: true` в `messenger_create_with_config`:
ядро закрывает прежний экземпляр **той же БД** до создания нового. Это позволяет
восстановиться после пересоздания Flutter engine, когда Android оставил процесс
с Go-ядром работающим, а Dart потерял handle. Другие БД не закрываются; вызовы
без флага сохраняют прежнее поведение. Повторный destroy старого handle безопасен.
RPC ограничен 4 MiB и таймаутом 30 секунд; для очень медленных каналов потребуется
адаптация таймаутов и объёма запросов каталога.

Собственная доставка — существующий протокол Huginn: E2E-конверты, подписи,
зашифрованные чанки, durable outbox, хранение у других клиентов и подтверждение
после записи в SQLite. Muninn хранит каталог и метаданные размещения чанков.
Для получения при выключенном отправителе нужен доступный storage peer, на
котором ранее подтверждено размещение. RNS ACK постановки в обработку сам по
себе не означает сохранение сообщения.

Старый HTTP mesh Muninn в RNS-режиме отключён. RNS transport nodes маршрутизируют
пакеты; автоматическая репликация каталогов нескольких Muninn пока не реализована.
У всех участников этого варианта должен быть общий каталог Muninn. Python mailbox
и формат БД предыдущего прототипа не используются и не мигрируются.

## Экономный фоновый RNS-приём

Один worker объединяет регистрацию, присутствие и проверку изменений входящих.
Загрузка и обработка сообщений выполняются отдельно, чтобы большая очередь
не задерживала продление присутствия. Курсор передаётся только после обработки.
`POST /api/v1/inbox/watch` выполняется внутри RNS RPC, без HTTP-сокета.
Первая подписка доказывает владение личным ключом и ключами групп; следующие
запросы передают только курсор. Сервер посылает `muninn/inbox/v1` по существующему
Link при записи метаданных чанков. Пропущенный push восстанавливается следующей
сверкой через 15 секунд. Курсор подтверждается после чтения либо сохранения
повтора доставки; полная сверка раз в 5 минут страхует внешние изменения БД.
Со старым сервером сохраняется прежний polling раз в 15 секунд.

UI получает C callback при появлении событий. Перед освобождением обработчика
его нужно отсоединить через `messenger_set_event_callback(handle, NULL)`.
`messenger_pending_notifications` возвращает до 64 сохранённых входящих сообщений;
после показа вызывается `messenger_ack_notification`. Очередь переживает завершение
процесса и переполнение канала событий. Миграция 016 не повторяет старую историю.

## Проверка

```sh
go test ./...
RNS_INTEGRATION=1 go test -timeout 3m ./internal/rnsnet
```

Сетевой тест запускает отдельные Go-процессы на loopback: RPC 128 KiB, обратный
вызов, повторное использование Link и сохранение identity. Для полной проверки
обоих репозиториев после `make build`:

```sh
go run ./scripts/rns-lab \
  --muninn /absolute/path/to/muninn/dist/muninn-rns \
  --core /absolute/path/to/huginn-messenger/dist/huginn-core
```

Лаборатория создаёт три RNS transport node в цепочке и три клиента, проверяет
каталог, сообщения, файл 128 KiB, offline с выключенным отправителем и перезапуск.
Логи и `report.json` сохраняются в напечатанной временной директории.

## Независимые релизы

Ветка `reticulum`, версия в `RNS_VERSION`, теги только `rns-v*`.
`main`, его `VERSION`, теги `v*` и workflow независимы. CI проверяет Go-тесты и
нативный RPC, собирает Linux amd64/arm64 архивы с SHA256SUMS. Huginn дополнительно
включает shared library и C header. GitHub Release помечен prerelease и
`latest=false`. Контейнеры: `ghcr.io/<owner>/<repository>-rns:edge` и `:rns-v0.2.0`.

После изменения `RNS_VERSION` и коммита:

```sh
git push -u origin reticulum
git tag rns-v0.2.0
git push origin rns-v0.2.0
```

CI требует, чтобы commit тега принадлежал `origin/reticulum`, а версия совпадала.
Внешние secrets не нужны: Actions использует `contents: write` для release и
`packages: write` для GHCR. Сам этот checkout ничего не публикует.

Старые инструкции: [README.webrtc.md](README.webrtc.md). Стандартный workflow `.github/workflows/build.yml` работает на `main`;
отдельный `.github/workflows/reticulum.yml` сохраняет RNS prerelease-канал.
