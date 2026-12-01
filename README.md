# huginn-core: Reticulum fork

Ветка `reticulum`, независимая версия `0.1.0`: **RNS и собственная доставка**.
Исполняемый Python runtime находится в [`reticulum/`](reticulum/README.md).
Старый Go-код сохранён; его исходное описание — [README.webrtc.md](README.webrtc.md).

```bash
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e './reticulum[test]'
huginn-core --state ./var/huginn-core init
make test
make build
```

[Запуск сети, контакты, offline и CLI](reticulum/docs/quickstart.md).
[Реализованный протокол и ограничения](reticulum/docs/implemented-rns-v1.md).

Это headless fork: один аккаунт/устройство, текст, файлы до 64 KiB,
постоянная очередь, E2E ciphertext, квитанции commit, mailbox и репликация.
Flutter, прежний C ABI, группы и миграция старых БД пока не поддерживаются.

## Независимые релизы

Обычный push в `reticulum` запускает тесты/сборку и обновляет
`ghcr.io/killbane1232/huginn-messenger-rns:edge`. Для выпуска измените одинаково
`reticulum/VERSION`, `reticulum/pyproject.toml` и
`reticulum/src/huginn_rns/__init__.py`, затем:

```bash
git push -u origin reticulum
git tag rns-v0.1.0
git push origin rns-v0.1.0
```

CI проверяет принадлежность тега ветке, запускает unit и пяти-процессный
RNS-тест, собирает `huginn-core-rns` wheel/sdist и SHA256SUMS. GitHub Release помечен
prerelease и не становится Latest. Docker-релиз публикуется в отдельный
`ghcr.io/killbane1232/huginn-messenger-rns:rns-v0.1.0`. Main и его релизы независимы.
Токен Actions использует `contents: write` только для release и
`packages: write` только для контейнера. Внешние secrets не нужны.

Dockerfile этой ветки запускает `huginn-core`. Старый Dockerfile сохранён как
`Dockerfile.webrtc`. Для старой Go-сборки используйте исходный Go toolchain;
в Huginn также сохранён `Makefile.webrtc`.

Старый workflow сохранён в `.github/legacy-workflows/build.yml` и не запускается
в этой ветке; workflow на `main` остаётся в своём исходном коммите.
