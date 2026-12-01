# Huginn и Muninn: RNS с собственной доставкой

Исполняемая headless-линия **0.1.0** на официальном Reticulum 1.6.1.
Команды: `huginn-core` и `muninn-rns`. Python 3.11+, Linux/macOS.

Реализованы личные сообщения, небольшие файлы до 64 KiB, шифрование для
получателя, подписанные контакты, постоянные inbox/outbox, квитанции commit,
офлайн-хранение и репликация Muninn с явным списком соседей. LXMF не используется.

- [Запуск и CLI](docs/quickstart.md)
- [Протокол, гарантии, лимиты и статус реализации](docs/implemented-rns-v1.md)
- [Исходное архитектурное предложение](docs/proposal-original.md)

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[test]'
python -m pytest -q
python -m build
```

Сетевой тест запускает пять настоящих RNS-процессов и проверяет доставку после
отключения отправителя и первого хранилища. Ему нужны локальные TCP-порты.
Быстрые проверки отдельно: `python -m pytest -q -m 'not network'`.

Ветки `reticulum` в `muninn` и `huginn-messenger` выпускаются самостоятельно:
теги `rns-vX.Y.Z`, отдельные wheel/sdist и образы `<repository>-rns`.
Сборка ветки не публикует релиз `main` и не обновляет его Docker-теги.
Snapshot общего runtime лежит в `reticulum/` каждого fork, внешний соседний
репозиторий для установки не требуется. Для сопровождения snapshots:
`python scripts/sync_forks.py` из исходного `huginn-reticulum`.

Это экспериментальная headless-линия. Flutter, C ABI старого Go-ядра,
Bot API, группы, несколько устройств и большие файлы ещё не перенесены.
Архитектурные документы исходного предложения содержат планы; фактический
контракт описан в `docs/implemented-rns-v1.md`.
