# Проверка 0.1.0 — 1 декабря 2026

Локальная среда: macOS arm64, Python 3.15.2, официальный RNS 1.6.1,
cryptography 50.0.2. CI дополнительно настроен на Linux/Python 3.11 и 3.13;
удалённый CI ещё не запускался.

- 21 проверка логики: подписи, доверие к контакту, шифрование/файлы, поддельные
  квитанции, дубликаты/конфликты ID, TTL, обновление истёкшей квитанции,
  транзакционный rollback, квоты, авторизация mailbox, restart,
  репликация/курсоры/epoch, недоступный сосед и отсутствие блокировки очереди
  неизвестными контактами.
- Реальная RNS-сеть: 5 отдельных процессов на loopback TCP,
  Alice—A—B—C—Bob. Офлайн-сообщение скопировано на C; Alice и A остановлены;
  Bob получил сообщение с C. После восстановления Alice/A получена проверенная
  квитанция commit. Затем Alice запущен без mailbox fallback и передал Bob
  файл 65536 байт по RNS; байты совпали, статус committed, дублей истории нет.
- SIGTERM при активных сетевых попытках завершает процессы штатно.
- Собраны wheel и sdist каждого fork; проверены состав архивов, установка
  wheel и запуск CLI. Версии пакета, runtime и release marker совпадают.
- Проверены YAML workflow, отдельные triggers `reticulum` / `rns-v*`,
  `--latest=false`, отдельный namespace контейнеров и хеши SOURCE.json.

Команды воспроизведения из корня любого fork после установки `./reticulum[test]`:

```bash
python -m pytest -q reticulum/tests -m 'not network'
python -m pytest -q reticulum/tests -m network --basetemp=/tmp/rns-check
python reticulum/scripts/check_release.py
python -m build reticulum --outdir dist
```

Docker отсутствует в локальной среде: контейнерная сборка здесь не запускалась.
Фактическая публикация GitHub Release/GHCR не выполнялась. NAT, радио, фон
мобильных ОС, большой публичный mesh и старый Flutter/C ABI не проверялись.
