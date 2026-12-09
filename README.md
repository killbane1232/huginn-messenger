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

## Кнопки и редактирование сообщений

`messenger_send_message_json(handle, request)` принимает `chat_id`, `text`,
`files`, `ttl_seconds` и `reply_markup.inline_keyboard` (двумерный массив
`{ "text": "Карта", "callback_data": "map" }`). Имена соответствуют
callback-подмножеству Telegram Bot API; `callback_data` — 1–64 UTF-8 байта.
Ответ отправки: `{"status":"ok","message_id":"...","message":{...}}`.
Прежние `messenger_send_message` / `messenger_send_file` сохранены и также
возвращают идентификатор сохранённой записи.

`messenger_send_callback_json(handle, request)` принимает `message_id`, `row`,
`column` и необязательные `expected_revision` / `expected_revision_id`.
Ядро выбирает кнопку и её автора из базы. Создаётся скрытый исходящий reply,
доступный боту как обычное событие `message`: `reply_parameters.message_id`,
`callback_query.id`, `callback_query.data`, `callback_query.button_text`.
В группе ответ адресован только автору кнопки. Скрытый исходящий ответ хранится
и доставляется, но исключён из пользовательской истории и уведомлений.

`messenger_edit_message(handle, request)` — общий API для всех клиентов.
Он принимает `message_id`, `text` и/или `reply_markup`; `chat_id` необязателен.
Менять можно только свои сообщения, включая группы, Saved Messages и failed
sends. Пропущенные поля сохраняются; `reply_markup: null` или пустая клавиатура
удаляет кнопки. Прикреплённые файлы, автор, ID и время создания неизменны.

Каждая правка — полный снимок изменяемых полей с сохраняемой в SQLite парой
`(revision, revision_id)` и временем `edited_at`. Счётчик растёт на основе
локальной актуальной версии, случайный UUID лексикографически разрешает равные
счётчики с разных устройств. Для одновременных офлайн-правок это детерминированный
выбор, а не сравнение часов. Доставка и репликация отбрасывают старые версии;
правка до оригинала ожидает его в базе. Подпись конверта проверяется по автору
исходного сообщения. Запись правки и очередь зашифрованных чанков атомарны.

Передача `expected_revision` и `expected_revision_id` защищает старый черновик
от перезаписи параллельной правки: несовпадение возвращает ошибку конфликта
без изменения базы. У исходного сообщения версия `0`, ID версии пустой.
Событие `message_edited` содержит актуальное сообщение с прежним `msg_id`;
клиенты заменяют содержимое и сравнивают версии при объединении событий с историей.
Новые уведомления при правке не создаются.

В `--stdio` отправка поддерживает `reply_markup` и возвращает `status: queued`,
`message_id`, `message`. Правка доступна через:

```json
{"id":"5","op":"edit","edit":{"message_id":"ORIGINAL_ID","text":"Новый текст","expected_revision":0,"expected_revision_id":""}}
```

Для кнопок и правок нужно обновить ядро у обеих сторон и пересобрать C ABI
потребителей (Flutter и Bot API). Старый протокол RTC text не переносит эти
поля: структурированные сообщения отправляются через общий зашифрованный outbox,
одинаковый для HTTP/WebRTC и RNS.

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

## Обычные ответы на сообщения

`messenger_send_message_json` и `--stdio` (`op: send`) принимают
`"reply_parameters": {"message_id": "ORIGINAL_ID"}` для текста, файлов и
текстовых стикеров, с клавиатурой или без неё. В Go доступен
`SendMessageWithOptions(..., MessageOptions{ReplyParameters: ...})`.
Имена полей соответствуют [ReplyParameters Telegram](https://core.telegram.org/bots/api#replyparameters);
в Huginn ID — строка. Пустой ID отклоняется. Ссылка не требует наличия
оригинала в локальной истории: сообщения могут доставляться не по порядку.

Поле сохраняется в истории, событиях, зашифрованном outbox, при retry и
редактировании. Обычный reply виден отправителю; скрывается только callback.
Текстовая цитата старых клиентов не содержит ID и не преобразуется в ссылку.

## Личные имена пиров

`messenger_set_peer_name(handle, peer_key, name)` сохраняет имя только для
владельца локальной базы. Пустое имя сбрасывает его; предел — 128 Unicode
символов. `messenger_get_peers`, `messenger_search_peers` и событие `peers`
возвращают поле `custom_name`, сохраняя исходные `login` и `signature_key`.
Поиск работает и по логину, и по личному имени.

Миграция 020 создаёт отдельную таблицу `peer_names`; обычное обновление
контакта не затрагивает имя. Имена и их сброс переносятся через relogin snapshot
и инкрементальную синхронизацию своих устройств. Новые поля необязательны,
поэтому старый snapshot не стирает имена. Конфликты сходятся по временной метке
правки, при равенстве — по строке имени. Для пересылки изменения третьему
устройству время импорта хранится отдельно от версии правки. Сетевой JSON
контактов не содержит личных имён. Клиент и ядро нужно пересобирать вместе.
