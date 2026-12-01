# Источники и границы выводов

Дата архитектурного предложения — 1 декабря 2026 года. Официальное руководство,
доступное при подготовке, обозначено как Reticulum 1.6.1. Ссылки на ветки
репозиториев изменяемые; перед испытаниями фиксируются конкретные release/commit
RNS, LXMF и выбранного альтернативного runtime.

## Первичные источники

| Источник | Для чего используется |
|---|---|
| [What is Reticulum](https://reticulum.network/manual/whatis.html) | Назначение стека и статус официальной Python-реализации |
| [Building Networks](https://reticulum.network/manual/networks.html) | Роли обычной инстанции и транспортного узла, организация связности |
| [Understanding Reticulum](https://reticulum.network/manual/understanding.html) | Identity, destinations, объявления, установление Link |
| [API Reference](https://reticulum.network/manual/reference.html) | Channel, Resource, Request/Response, идентификация и ограничения размеров |
| [Configuring Interfaces](https://reticulum.network/manual/interfaces.html) | TCP, Backbone, AutoInterface, радио и discovery |
| [Using Reticulum](https://reticulum.network/manual/using.html) | Конфигурационные каталоги и shared instance |
| [Getting Started Fast](https://reticulum.network/manual/gettingstartedfast.html) | Bootstrap и публичные точки входа |
| [LXMF](https://github.com/markqvist/LXMF) | Маршрутизатор сообщений и propagation |
| [Пример отправителя LXMF](https://github.com/markqvist/LXMF/blob/master/docs/example_sender.py) | Явный выбор режима доставки и propagation node |
| [lxmd](https://github.com/markqvist/LXMF/blob/master/LXMF/Utilities/lxmd.py) | Параметры peering, роли и лимиты реализации |
| [LXMessage](https://github.com/markqvist/LXMF/blob/master/LXMF/LXMessage.py) | Низкоуровневые состояния, которые нужно сопоставить с UI |
| [LXMRouter](https://github.com/markqvist/LXMF/blob/master/LXMF/LXMRouter.py) | Повторы, лимиты и жизненный цикл маршрутизатора |
| [Reticulum-Go](https://github.com/Quad4-Software/Reticulum-Go) | Кандидат runtime с заявленным экспериментальным статусом |

## Что является предложением этого проекта

Роли Muninn, модель корневого аккаунта и отдельных устройств, прикладные ACK,
пути `/v1/...`, карточки контактов, группы, зашифрованное файловое хранилище,
политики TTL и оценки трудоёмкости — проектные решения. Они не приписываются
официальному стеку и требуют реализации.

Переход от достижимости destination к уменьшению собственного сетевого кода —
архитектурная гипотеза. Пропускная способность, время восстановления, работа
на мобильных устройствах, расход батареи и стоимость серверов определяются
испытаниями, а не наличием соответствующего API.

## Что нельзя выводить из документации автоматически

- Успешный Link не означает прямой IP-канал между двумя клиентами за NAT.
- Propagation не доказывает требуемое число устойчивых копий сообщения.
- Получение транспортной квитанции не доказывает commit истории Huginn.
- Наличие интерфейса для радио не обещает продуктовую задержку доставки.
- Поддержка Resource не доказывает возобновление через перезапуск процесса.
- Заявленная совместимость порта не заменяет проверки нужных RNS и LXMF сценариев.
- Адресуемый аккаунт не является готовым протоколом нескольких устройств.

Эти границы отражены в [контракте протокола](protocol.md),
[хранении](storage-and-mesh.md) и [программе оценки](evaluation.md).
