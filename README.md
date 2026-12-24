# Huginn Messenger · Rust

Ветка `rust` содержит библиотеку и консольный клиент. [Графический клиент](https://github.com/killbane1232/huginn-messenger-flutter/tree/rust), [Bot API](https://github.com/killbane1232/huginn-bot-api/tree/rust) и [Muninn](https://github.com/killbane1232/muninn/tree/rust) закрепляют конкретную ревизию этого репозитория подмодулем.

| Пакет | Назначение |
|---|---|
| [huginn-core](crates/core) | Сообщения, история, группы, настройки, очередь и миграции SQLite |
| [huginn-wire](crates/wire) | Форматы сообщений и частей файлов |
| [huginn-rns](crates/rns/README.md) | Reticulum, интерфейсы сети и профили устройств |
| [huginn-network](crates/network) | Доставка, каталог Muninn, синхронизация и перенос аккаунта |
| [huginn-cli](crates/cli/README.md) | Команды JSON Lines через stdin и stdout |

## Запуск

Нужны Rust stable, компилятор C для встроенной SQLite и Make для сокращённых команд. Для локальной проверки можно создать профиль в памяти.

```sh
cargo build --release --locked -p huginn-cli
printf '%s\n' '{"op":"info"}' | target/release/huginn-cli --offline --stdio --db :memory: --username test
```

[Справочник CLI](crates/cli/README.md) описывает подключение и команды. В контейнере оставьте stdin открытым и дайте пользователю 65532 доступ на запись в каталог профиля. При работе с существующей базой используйте отдельную копию закрытого профиля. Открытие применяет миграции. Не запускайте несколько клиентов с одним каталогом Reticulum.

## Загрузка вложений

Для ручной загрузки вызовите `Core::with_manual_downloads()` до запуска сети. В этом режиме входящие вложения получают статус `available`. После выбора файла вызовите `Core::retry_download(file_id)` и `Network::wake_download(file_id)`. Запрос действует на текущем устройстве и сохраняется при перезапуске клиента. По умолчанию ядро продолжает загружать вложения автоматически.

## Проверки

```sh
make check test
MUNINN_TEST_BINARY=/absolute/path/to/muninn-rns make test-network
```

Сетевые тесты создают свои временные профили и TCP-серверы на 127.0.0.1. Публичный сервер не нужен. Ранее опубликованный C ABI и старые сборочные сценарии для Go остаются в ветке `main`. Rust-клиенты используют библиотеки напрямую.
