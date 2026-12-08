# Huginn Messenger — архитектура Go-ядра

Документ описывает текущую реализацию native-ядра Huginn.
Flutter загружает shared library и вызывает экспортированный C ABI из
`bridge.go`; отдельного web UI в Go-ядре нет.

Muninn хранит directory-записи, сигналы и метаданные чанков. Открытый текст и
содержимое файлов в Muninn не отправляются.

## 1. Компоненты

```mermaid
flowchart TB
    Flutter[Flutter<br/>Dart FFI]

    subgraph Huginn[Huginn Go shared library]
        ABI[bridge.go C ABI]
        Core[internal/messenger]
        Store[(SQLite)]
        RTC[internal/webrtc]
        MC[internal/muninn]
    end

    Muninn[Muninn service<br/>REST + WebSocket]
    Peers[Huginn peers<br/>WebRTC DataChannel]

    Flutter <--> ABI
    ABI <--> Core
    Core <--> Store
    Core <--> RTC
    Core <--> MC
    MC <--> Muninn
    RTC <--> Peers
```

Основные каталоги:

| Каталог | Назначение |
|---|---|
| `internal/messenger` | Жизненный цикл, доставка, группы, файлы и relogin |
| `internal/muninn` | REST-клиент и signaling WebSocket-клиент |
| `internal/webrtc` | P2P PeerConnection и DataChannel protocol |
| `internal/chunk` | Разбиение, шифрование, подпись и сборка чанков |
| `internal/store` | SQLite, миграции и локальные снимки |
| `bridge.go` | Экспортированный C ABI и очередь событий для Flutter |

## 2. Идентичность, регистрация и heartbeat

Устройство имеет два связанных идентификатора:

- `Messenger.ID` — UUID конкретного WebRTC endpoint;
- `Messenger.Key` — пользовательский ключ `login:signature_public_key`.

Несколько устройств после relogin могут иметь один пользовательский ключ, но
разные endpoint ID.

```mermaid
sequenceDiagram
    participant H as Huginn
    participant DB as SQLite
    participant M as Muninn

    H->>DB: загрузить или создать keys и peer_id
    H->>H: Key = username + ":" + signPublic
    H->>M: POST /api/v1/peers
    Note over H,M: id, login, encryption_key,<br/>signature_key, ttl_seconds, peer_flag
    M-->>H: 200 OK

    loop каждые 15 секунд
        H->>M: POST /api/v1/peers/{endpointID}/heartbeat
        M-->>H: актуальная запись Peer
    end
```

Первичная регистрация использует TTL 120 секунд. Текущая реализация heartbeat
передаёт `ttl_seconds=15`; Muninn обновляет `last_seen` и принимает переданный
TTL. Если Muninn отвечает `peer not found`, клиент повторяет полную регистрацию.

## 3. Поиск пиров

```mermaid
sequenceDiagram
    participant UI as Flutter UI
    participant H as Messenger
    participant DB as SQLite stored_peers
    participant M as Muninn

    UI->>H: SearchPeers(query)
    H->>DB: SearchStoredPeers(query)
    DB-->>H: локальные контакты
    H->>M: GET /api/v1/peers
    M-->>H: активные endpoint-записи
    H->>H: merge по user key
    H-->>UI: список Peer
```

Локальные контакты позволяют показывать ранее известных пользователей, даже
если они сейчас недоступны. Активные записи Muninn обновляют endpoint ID, ключи,
`last_seen` и TTL. Собственный пользовательский ключ исключается из результата.

## 4. Сигналинг WebRTC

Muninn не является WebRTC peer. Основной signaling transport между Huginn и
Muninn — обычный WebSocket.

### 4.1. WebSocket — основной путь

```mermaid
sequenceDiagram
    participant A as Alice
    participant M as Muninn /api/v1/ws
    participant B as Bob

    A->>M: WebSocket connect ?peer_id=aliceEndpoint
    B->>M: WebSocket connect ?peer_id=bobEndpoint

    A->>A: CreateOffer(bobEndpoint)
    A->>M: connect_to_peer {target_id, offer}
    M-->>B: incoming_signal {from, type:"offer", data}
    B->>B: HandleOffer + CreateAnswer
    B->>M: signal_relay {target_id, from, type:"answer", data}
    M-->>A: incoming_signal {from, type:"answer", data}
    A->>A: SetRemoteDescription(answer)
    Note over A,B: P2P DataChannel открыт
```

WebSocket URL строится из адреса Muninn:

```text
http  -> ws://host/api/v1/ws?peer_id=<endpointID>
https -> wss://host/api/v1/ws?peer_id=<endpointID>
```

Клиент пытается восстановить WebSocket каждые пять секунд. Muninn держит map
активных соединений по endpoint ID. Если target не подключён, сигнал сохраняется
в Store и будет доставлен при следующем WebSocket connect или HTTP polling.

### 4.2. HTTP polling — fallback

```mermaid
sequenceDiagram
    participant A as Alice
    participant M as Muninn
    participant B as Bob

    A->>M: POST /api/v1/peers/{bobID}/signals
    loop каждые 500 ms
        B->>M: GET /api/v1/peers/{bobID}/signals
        M-->>B: offer/answer queue
    end
```

Polling включается опцией `WithPoll`. Даже без него цикл каждые 500 мс
обрабатывает сигналы, уже доставленные из WebSocket callback в локальный канал.

### 4.3. RPC-формат

Все signaling-сообщения сейчас являются JSON text frames.

Request:

```json
{"id":"uuid","method":"connect_to_peer","params":{"target_id":"bob","offer":"..."}}
```

Response:

```json
{"id":"uuid","result":{},"error":""}
```

Notification:

```json
{"method":"incoming_signal","params":{"from":"alice","type":"offer","data":"..."}}
```

Поддерживаемые методы:

| Метод | Направление | Назначение |
|---|---|---|
| `connect_to_peer` | client → Muninn | Передать начальный offer |
| `signal_relay` | client → Muninn | Передать offer/answer целевому endpoint |
| `incoming_signal` | Muninn → client | Push входящего сигнала |

## 5. Отправка сообщения

`Messenger.SendMessage` сначала проверяет получателя, читает и шифрует вложения
и текст, затем одной транзакцией сохраняет сообщение, `chunks` и
`pending_chunks`. Ошибка подготовки или записи возвращается сразу. Успех
означает приём в устойчивую локальную очередь, а не доставку получателю.

После commit доставка запускается через bounded worker pool из восьми workers
и очереди на 128 задач. Если pool заполнен, данные остаются в SQLite до
`pendingChunkLoop`. `SendMessageSync` дополнительно выполняет первую попытку
сетевой доставки до возврата; сетевой отказ оставляет принятую задачу в очереди.

```mermaid
flowchart TB
    A[SendMessage] --> B[find peer or local group]
    B --> C[read files and encrypt all payloads]
    C --> D[commit message and pending chunks atomically]
    D --> Q[return success and schedule delivery]
    Q --> E{Direct text delivery allowed?}
    E -->|text, direct peer| F[ConnectPeer and wait up to 5 s]
    F --> G{DataChannel open?}
    G -->|yes| H[Send direct WebRTC chat]
    G -->|no| I[distribute durable chunks]
    H --> I
    E -->|file or group| I
```

Прямая WebRTC-структура содержит текст, UTC timestamp и `msg_id`, но не
метаданные файлов. Поэтому сообщения с файлами всегда проходят через chunk
delivery. Входящие прямые сообщения сохраняются в SQLite и публикуются
подписчикам ядра.

## 6. Офлайн-доставка чанками

`chunk.ChunkSize` равен 1024 байтам. Каждый envelope шифруется с помощью
X25519/AES-256-GCM и подписывается Ed25519.

```mermaid
sequenceDiagram
    participant A as Sender
    participant ADB as Sender SQLite
    participant M as Muninn
    participant S as Storage peers
    participant B as Recipient

    A->>A: serialize MessagePayload
    A->>A: SplitAndEncrypt, 1 KiB chunks
    A->>ADB: QueueOutgoing transaction, placed=false
    A->>M: POST /api/v1/files/{msgID}/chunks
    Note over A,M: metadata for sender itself
    A->>M: GET /api/v1/peers/best?n=10
    M-->>A: ranked peers
    A->>M: POST /api/v1/files/{msgID}/chunks
    Note over A,M: holder peer metadata
    A->>S: WebRTC chunk_store_batch with request_id
    S->>S: commit chunks to SQLite
    S-->>A: chunk_store_ack with matching request_id
    A->>ADB: MarkChunkPlaced

    loop recipient polling every 15 s
        B->>M: GET /api/v1/recipient/chunks?recipient_id=...&date_from=...
        M-->>B: ChunkRecord[]
    end
    B->>S: WebRTC chunk_get
    S-->>B: encrypted envelopes
    B->>B: verify hash and signature, decrypt, assemble
```

Muninn хранит только `ChunkRecord`: file ID, index, sender/recipient keys,
expected hash, holder endpoint, флаги, timestamps и TTL. Фактические байты
остаются в SQLite Huginn-пиров.

Подпись манифеста строится по payload:

```text
muninn/expected/v1
{file_id}
{chunk_index}
{normalized_hash}
```

Storage-пир проверяет хэш и сохраняет чанк перед ACK. Подписанный отчёт о чанке
отправляется отдельно: отказ Muninn не отменяет запись и подтверждение.
Muninn проверяет отчёт и обновляет quality score source peer.

Batch содержит не более 16 чанков. ACK относится к конкретному запросу и пиру;
ошибка записи или таймаут оставляют данные в очереди. Поле `request_id` и
сообщение `chunk_store_ack` расширяют WebRTC-протокол без изменения C ABI.
Старые storage-пиры принимают batch, но не подтверждают его: отправитель
сохраняет исходные данные и продолжает повторы до TTL.

## 7. Получение и восстановление

Клиент опрашивает один endpoint для личного пользовательского ключа и по одному
ключу `groupUID:groupSignPublic` для каждой локальной группы:

```text
GET /api/v1/recipient/chunks?recipient_id=<key>&date_from=<unix>
```

Записи группируются по `file_id`. Для каждого уникального индекса ядро сначала
проверяет локальный SQLite, затем запрашивает holder peer по WebRTC. После
получения полного набора проверяются registered hash и подпись отправителя,
payload расшифровывается и сохраняется как `ChatMessage`.

До обработки сообщения ядро записывает его в `failed_chunks`. Запись остаётся
до успешного сохранения сообщения, включая сбои поиска отправителя, проверки
подписи, расшифровки и SQLite. Повторы читают полный манифест и переживают
перезапуск. Если запись повтора не удалась, курсор не сдвигается.

`date_from` основан на локальном `last_chunk_check` по `updated_at` манифеста
(с fallback на `created_at` для старых серверов). Клиент передаёт `lastCheck-1`,
чтобы не потерять записи с одинаковым Unix timestamp.

Mark-as-read является отдельной операцией:

```text
POST /api/v1/chunks/read
payload = "muninn/read/v1\n{file_id}"
```

## 8. Pending chunks и TTL

Контакт разрешается по постоянному ключу `login:signature` сначала из памяти,
затем из SQLite. Сохранённые криптографические ключи позволяют подготовить текст
и вложения без активного endpoint: отсутствие `peer.ID`, истечение TTL в Muninn
и недоступность directory не блокируют локальную очередь. При необходимости
endpoint запрашивается отдельно в фоновой доставке или при получении чанков;
запрос загрузки отменяется вместе с самой загрузкой. Обновления ключей контакта
сохраняются в SQLite, а пустые поля ответа не стирают уже известные ключи.

Если получатель не найден, `SendMessage` сохраняет в `messages` запись с
`send_error = "recipient not found"` и исходным `ttl_seconds`, публикует событие
сообщения и возвращает успех локального сохранения. Чанки ещё не создаются;
вложения сохраняют имя и локальный путь. Ошибка переживает перезапуск.
Такие записи не экспортируются в relogin/state sync до успешной переотправки.

`RetryMessage` повторяет поиск получателя и подготовку вложений. Транзакция
`RetryOutgoing` заменяет запись с тем же `message_uid` и одновременно сохраняет
чанки; при ошибке исходная запись остаётся в истории. TTL доставки начинается
с момента успешной переотправки, дата сообщения сохраняется. Удаление через
`DeleteFailedMessage` разрешено только для неотправленных записей и сохраняет
локальный tombstone. C ABI: `messenger_retry_message` возвращает обновлённое
сообщение, `messenger_delete_failed_message` удаляет неотправленное сообщение.

```mermaid
stateDiagram-v2
    [*] --> Pending: QueueOutgoing, placed=false
    Pending --> Placed: storage ACK after SQLite commit
    Pending --> Expired: TTL elapsed
    Placed --> Expired: TTL elapsed
    Expired --> [*]: cleanup
```

`pendingChunkLoop` каждые десять секунд выбирает неразмещённые чанки, группирует
их по recipient key и повторяет регистрацию своей копии в Muninn независимо от
наличия других пиров. Затем подключается к quality-ranked пирам и отправляет
batch. Файловые чанки тоже входят в очередь с `persist=true` и пустым recipient.
Размещение выполняется одним worker за раз; остальные задачи остаются в SQLite.

`chunkCleanupLoop` удаляет истёкшие чанки и pending records по исходному TTL;
повтор передаёт только оставшееся время. Наличие исходящего сообщения в истории
не позволяет удалить его чанки раньше TTL, даже после размещения на другом пире.
При отсутствии основной копии `GetChunk` восстанавливает данные из pending.
Миграция 011 сбрасывает старые отметки `placed` и курсоры получения для повторной
проверки доступных манифестов; сообщения дедуплицируются по `message_uid`.

## 9. Фоновые процессы

| Процесс | Интервал | Работа |
|---|---:|---|
| `heartbeatLoop` | 15 s | Heartbeat endpoint и повторная регистрация при 404 |
| `peerRefreshLoop` | 15 s | Обновление пиров, поиск и повтор получения сообщений |
| `signalPollLoop` | 500 ms | HTTP fallback и обработка WebSocket signals |
| `rtcReconnectLoop` | 5 s | Восстановление signaling WebSocket |
| `pendingChunkLoop` | 10 s | Размещение `placed=false` чанков |
| `fileDownloadLoop` | 15 s | Повторная загрузка ожидающих файлов |
| `chunkCleanupLoop` | 5 min | Очистка истёкших, завершённых и failed chunks |

Все циклы завершаются через общий `context.Context`. При shutdown ядро отменяет
context, закрывает signaling и WebRTC, ждёт background goroutines и worker pool,
после чего закрывает SQLite.

## 10. Flutter C ABI и события

`bridge.go` хранит native-инстансы по числовому handle. Сложные ответы
возвращаются JSON-строками; вызывающая сторона освобождает их через
`messenger_free_string`.

Основные группы экспортов:

| Операция | C ABI |
|---|---|
| Lifecycle | `messenger_create_with_config`, legacy `messenger_create` / `messenger_create_with_peer_flag`, `messenger_destroy` |
| Identity/config | `messenger_get_me`, `messenger_get_config`, `messenger_save_config` |
| Peers/history | `messenger_get_peers`, `messenger_search_peers`, `messenger_get_messages_paginated` |
| Send | `messenger_send_message`, `messenger_send_file` |
| Groups | `messenger_create_group`, `messenger_get_groups`, `messenger_invite_to_group` |
| Events | `messenger_get_event` |
| Read state | `messenger_mark_read` |
| Relogin | `messenger_generate_relogin_signature`, `messenger_apply_relogin_signature` |
| Files | `messenger_set_downloads_dir`, `messenger_get_downloads_dir`, `messenger_get_file_path` |

Go event loop подписывается на `peers`, `message` и `file_ready` и складывает
события в очередь ёмкостью 100. При переполнении новое событие отбрасывается.
Flutter восстанавливает полное состояние отдельными history/peer вызовами.

## 11. Групповые чаты

### 11.1. Модель

Группа хранится локально как:

```text
uid, name,
enc_private, enc_public,
sign_private, sign_public,
created_at
```

`uid` используется в UI как `chat_id`, а chunk recipient key имеет вид
`uid:sign_public`. Групповые ключи общие для участников.

### 11.2. Создание и приглашение

```mermaid
sequenceDiagram
    participant A as Creator
    participant DB as SQLite
    participant B as Invitee

    A->>A: Generate group X25519 and Ed25519 keys
    A->>DB: CreateGroupChat
    A->>B: direct message "__group_invite__:" + JSON keys
    B->>B: checkInviteText
    B->>DB: CreateGroupChat if missing
    B->>B: publish readable invitation message
```

Invite payload содержит закрытые групповые ключи, но проходит через обычный
зашифрованный direct-message transport. Его нельзя логировать или передавать в
открытом виде.

### 11.3. Отправка и получение

Отдельной функции `SendGroupMessage` нет. UI вызывает обычный
`SendMessage(groupUID, ...)`; ядро находит группу в SQLite, подставляет её ключи
и использует chunk delivery. Файлы в группах поддерживаются тем же
`SendMessage(..., filePaths, ...)`.

Получатель опрашивает Muninn по `groupUID:signPublic`, расшифровывает envelope
групповым private key и сохраняет сообщение с `chat_id=groupUID`.

Отдельных `groupHeartbeatLoop` и `RegisterAsPeer` в текущей реализации нет.
Группа не является самостоятельным WebRTC endpoint.

## 12. Файлы

Файл сначала разбивается на 1 KiB chunks и шифруется случайным симметричным
ключом. `FileMeta` в сообщении содержит:

- `file_id`, hash и decryption key;
- количество чанков и имя;
- локальный путь только на устройстве, где файл уже существует;
- optional `source_peer_id` для фоновой загрузки после relogin.

Локальные пути удаляются из сетевого payload. После получения сообщения
`processReceivedFile` запрашивает недостающие части, восстанавливает файл в
downloads directory и публикует `file_ready`.

## 13. Relogin

Relogin переносит пользовательские ключи и согласованный снимок локального
состояния, сохраняя endpoint ID целевого устройства.

### 13.1. Авторизация

Формат ключа:

```text
sourceEndpointID:base64(32-byte challenge).base64(ed25519 signature)
```

Цель находит endpoint источника через Muninn и проверяет подпись его публичным
ключом. Источник повторно проверяет тот же challenge собственным публичным
ключом перед выдачей данных.

## 13. Relogin (перенос идентичности)

### 13.1. Назначение

Relogin копирует с одного устройства на другое идентичность и локальное состояние пользователя: ключи, историю сообщений, direct-контакты и групповые чаты. После relogin целевой пир получает те же ключи шифрования и подписи, что и пир-источник, и может выступать от его имени.

Локальные пути и содержимое файлов в снимок не входят. Для каждого вложения передаются только метаданные (`file_id`, hash, ключ расшифровки, число чанков, имя и peer ID исходного устройства). Целевое устройство сохраняет такой указатель и загружает чанки в фоне с исходного устройства или storage-пиров.

### 13.2. Репликация

```mermaid
sequenceDiagram
    participant T as Target
    participant S as Source

    T->>S: relogin_request {signature}
    S->>S: verify challenge signature
    S->>S: export keys + replication snapshot
    S->>S: strip local file paths, gzip, SHA-256
    S-->>T: relogin_response {keys_data, transfer_id, chunk_count, sha256}
    loop chunks up to 32 KiB
        S-->>T: relogin_chunk {transfer_id, index, data}
    end
    T->>T: verify SHA-256 and snapshot version
    T->>T: transactional import
    T->>T: save source identity, preserve own endpoint ID
    T->>T: queue file downloads from source/storage peers
```

Снимок версии 1 включает сообщения, direct contacts и группы. Физические файлы
не копируются внутри snapshot: передаются только безопасные metadata pointers,
а содержимое догружается асинхронно.

Одна операция relogin имеет timeout две минуты. DataChannel backpressure
ограничивает накопленный send buffer значением 512 KiB.

## 14. Репликация состояния между устройствами

После успешного `Register` клиент запрашивает в Muninn все активные endpoints с
тем же точным пользовательским ключом `login:signature`. Для каждого endpoint,
кроме собственного `Messenger.ID`, автоматически создаётся WebRTC-соединение.
Входящее соединение допускается к репликации только после повторной проверки,
что удалённый endpoint зарегистрирован с тем же ключом и его TTL не истёк.

При открытии DataChannel обе стороны отправляют `state_sync_request` и независимо
передают свою дельту. Таблица
`last_state_check(peer_id, last_check_datetime)` хранит для каждого физического
endpoint верхнюю границу последней подтверждённой исходящей синхронизации.
Экспорт выбирает сообщения из всех чатов за интервал
`[last_check_datetime, checkpoint]`, поэтому включает как полученные, так и
отправленные сообщения.
Граница сравнивается с локальным `messages.state_updated_at`, который ставится
при вставке записи, а не с исходным timestamp сообщения. Поэтому сообщение,
доставленное офлайн с давним `created_at`, всё равно попадёт в следующую дельту.
Нижняя граница включена намеренно: запись на том же такте часов может быть
отправлена повторно, но не будет потеряна; `message_uid` делает импорт
идемпотентным.

```mermaid
sequenceDiagram
    participant A as Endpoint A
    participant B as Endpoint B

    A->>B: state_sync_request
    B->>A: state_sync_request
    A->>A: export [last_check[B], checkpoint A]
    B->>B: export [last_check[A], checkpoint B]
    A-->>B: state_sync_manifest + state_sync_chunk(s)
    B-->>A: state_sync_manifest + state_sync_chunk(s)
    A->>A: verify SHA-256 and insert absent messages
    B->>B: verify SHA-256 and insert absent messages
    A-->>B: state_sync_ack(checkpoint B)
    B-->>A: state_sync_ack(checkpoint A)
    A->>A: persist last_check[A-side peer]
    B->>B: persist last_check[B-side peer]
```

Дельта версии 1 сериализуется в JSON, сжимается gzip, проверяется SHA-256 и
передаётся чанками до 32 KiB с тем же ограничением DataChannel backpressure,
что и relogin. Импорт выполняется транзакционно и добавляет только отсутствующие
`message_uid`: существующая локальная запись не перезаписывается, поскольку она
может содержать путь к уже загруженному файлу. В передаваемых сообщениях
`file_path` удаляется, а `source_peer_id` указывает endpoint-источник. Курсор
продвигается только после успешного импорта и `state_sync_ack`; после обрыва
неподтверждённая дельта будет безопасно отправлена повторно.

| Тип | Назначение |
|---|---|
| `state_sync_request` | Запросить дельту удалённого endpoint |
| `state_sync_manifest` | Передать `transfer_id`, checkpoint, число чанков и SHA-256 |
| `state_sync_chunk` | Передать часть gzip-дельты |
| `state_sync_ack` | Подтвердить импорт или вернуть ошибку |

## 15. Сводка transport-протоколов

| Назначение | Transport | Формат |
|---|---|---|
| Регистрация, peers, chunk metadata | HTTP(S) Muninn | JSON |
| Основной signaling | WS(S) `/api/v1/ws` | JSON text frames |
| Fallback signaling | HTTP(S) signals endpoints | JSON |
| P2P text/chunks/files/relogin/state sync | WebRTC DataChannel | binary frame с JSON envelope/payload |
| Standalone live UI | local HTTP SSE | text/event-stream + JSON data |
| Flutter integration | in-process C ABI | UTF-8 JSON strings |

Маршруты Muninn всегда следует сверять с соседним
`muninn/internal/api/server.go`, а C ABI — с экспортами в `bridge.go`.
    participant A as Alice (source)
    participant B as Bob (target)
    participant M as Muninn

    Note over A: GenerateReloginSignature()
    A->>A: Generate 32-byte challenge
    A->>A: Sign challenge with Ed25519 private key
    Note over A: Output: "alice:base64(challenge).base64(sig)"

    Note over A: Copy signature (out-of-band)

    Note over B: ApplyReloginSignature(signature)
    B->>B: Parse "alice:base64(challenge).base64(sig)"
    B->>B: Verify signature with Alice's public key
    B->>B: If valid → connect to Alice via WebRTC
    B->>A: WebRTC connect + send relogin_request

    A->>A: Verify signature against own public key
    Note over A: Proves Alice herself created the challenge
    A->>A: Read keys.conf
    A->>A: Build SQLite snapshot
    A->>A: Remove local file paths, gzip + SHA-256
    A->>B: relogin_response {keys_data, transfer_id, chunk_count, sha256}
    loop Snapshot chunks
        A->>B: relogin_chunk {transfer_id, index, data}
    end

    B->>B: Verify SHA-256 and import snapshot transactionally
    B->>B: Write keys.conf (overwrite)
    B->>B: Queue file pointers for background download
    Note over B: Bob keeps its endpoint peer ID and now has Alice's identity/state
```

### 13.3. Формат подписи

```
peerID:base64(challenge).base64(signature)
```

- `peerID` — ID пира, к которому нужно подключиться (Alice)
- `challenge` — 32 случайных байта
- `signature` — Ed25519-подпись `challenge`, созданная приватным ключом Alice

### 13.4. Проверка подписи

При получении `relogin_request` сторона-источник (Alice) извлекает challenge из подписи и верифицирует его своим собственным публичным ключом:

```go
crypto.Verify(m.signPublic, challenge, sig) // true только если подпись создана m.signPrivate
```

Поскольку только Alice знает свой приватный ключ, только она могла создать данную подпись. Если подпись валидна — значит, Alice сама сгенерировала этот challenge, и Bob действует с её разрешения.

Сторона-цель (Bob) также верифицирует подпись перед подключением к Alice — это подтверждает, что signature была создана именно Alice.

### 13.5. Передача ключей и данных

После верификации подписи Alice читает `keys.conf`, строит согласованный снимок таблиц `messages`, `stored_peers` и `group_chats`, удаляет из сообщений локальные `file_path`, затем сжимает снимок gzip. Канал WebRTC уже защищён DTLS-шифрованием, дополнительное шифрование не требуется.

Сжатый снимок разбивается на сообщения размером не более 32 KiB. Bob собирает их по `transfer_id`, проверяет SHA-256 и импортирует снимок одной SQLite-транзакцией. Импорт идемпотентно объединяет записи по их первичным ключам и не удаляет локальные записи целевого устройства. Только после успешного импорта Bob сохраняет новые ключи и конфигурацию.

Физический `peer_id` Bob не заменяется на `peer_id` Alice: устройства остаются отдельными WebRTC endpoints с одной пользовательской криптографической идентичностью. Это также позволяет Bob после пересоздания Go-инстанса продолжить фоновую загрузку файлов непосредственно с Alice.

### 13.6. Протокол WebRTC

Типы сообщений relogin в `internal/webrtc/webrtc.go`:

| Тип | Направление | Структура |
|-----|-------------|-----------|
| `relogin_request` | Bob → Alice | `{signature: "alice:challenge.sig"}` |
| `relogin_response` | Alice → Bob | `{keys_data, transfer_id, chunk_count, sha256, error?}` |
| `relogin_chunk` | Alice → Bob | `{transfer_id, index, data}` |

### 13.7. C-bridge API

| Функция | Описание |
|---------|----------|
| `messenger_generate_relogin_signature` | Сгенерировать подпись: `() → {signature}` |
| `messenger_apply_relogin_signature` | Применить подпись: `(signature) → {status}` |

### 13.8. Важные замечания

- **Relogin не требует хранения состояния.** Alice не запоминает созданные challenge'и — верификация подписи доказывает, что она сама её создала.
- **После relogin старые ключи Bob'а теряются.** Если Bob не сохранил их отдельно, он не сможет восстановить свою старую идентичность.
- **Endpoint peer ID не меняется.** Relogin меняет пользовательский login и криптографические ключи, но сохраняет уникальный ID устройства.
- **После relogin Flutter пересоздаёт Go-инстанс.** Новый экземпляр регистрируется на Muninn с прежним endpoint `peer_id`, новым login/ключами и возобновляет фоновые загрузки по сохранённым файловым указателям.

### ICE-профили выбранного Muninn

Конфигурация `muninn_ice` содержит локальные STUN/TURN-профили по нормализованному
origin Muninn. `Messenger.New` выбирает сервер и передаёт его профиль в WebRTC
manager. При смене Muninn `SetICEServers` атомарно заменяет конфигурацию для новых
PeerConnection, сохраняя транспорт существующих соединений. Ручное изменение
профиля в Flutter сохраняет SQLite и пересоздаёт native-инстанс. Профили глубоко
копируются, удаляются вместе с сервером и не входят в регистрационные запросы.


### Избранное (Saved Messages)

Зарезервированный `chat_id = __saved_messages__` не является адресом пира или
группы. `SendMessage` и `SendMessageSync` сохраняют запись и зашифрованные
вложения одной транзакцией SQLite, без `pending_chunks`, уведомлений,
регистрации чанков в Muninn или обычной RTC-отправки. Вложения восстанавливаются
из БД, поэтому удаление исходного файла не уничтожает сохранённую копию.

История входит в relogin snapshot и state sync для устройств с одинаковыми
login и ключом подписи. State sync повторяется каждые 15 секунд, включая уже
открытые соединения. Импорт заметки публикует событие для обновления интерфейса.
Миграция 017 помечает вложения в `saved_message_files` при локальном сохранении
и импорте. Они передаются только авторизованным репликам, не запрашиваются у
сторонних хранилищ и не удаляются по TTL. Маркер доступа сохраняется даже после
ручной очистки, чтобы оставшиеся чанки не стали доступны посторонним пирам.
