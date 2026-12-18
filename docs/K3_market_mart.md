# К3. Витрина рынка

Факт рынка — одна игра из каталога на переданную дату снимка, ключ `(game_key, snapshot_date_key)`. Снимок содержит цену, полученный в источнике диапазон владельцев, счётчики каталога и онлайн. Таблица `dm.dim_game` предоставляет идентификатор, имя и год релиза. `dm.dim_date` используется для даты снимка, диапазон годов релиза определяется самим каталогом. Жанры и студии присоединяются через мосты.

```mermaid
erDiagram
    DIM_GAME ||--o{ FACT_MARKET_SNAPSHOT : identifies
    DIM_DATE ||--o{ FACT_MARKET_SNAPSHOT : dates
    DIM_PRICE_SEGMENT o|--o{ FACT_MARKET_SNAPSHOT : segments
    DIM_GAME ||--o{ BRIDGE_GAME_GENRE : has
    DIM_GENRE ||--o{ BRIDGE_GAME_GENRE : groups
    DIM_GAME ||--o{ BRIDGE_MARKET_DEVELOPER : credits
    DIM_GAME ||--o{ FACT_REVIEW_DAILY : joins
    DIM_DATE ||--o{ FACT_REVIEW_DAILY : dates
    DIM_LANGUAGE ||--o{ FACT_REVIEW_DAILY : groups
```

| Вход DDS | Выход DM | Правило |
|---|---|---|
| `dds.game` с `is_catalog=true` | `dm.dim_game`, `dm.fact_market_snapshot` | Сохранить суррогатный ключ при повторе. Входное число игр сверить. Дату передаёт вызывающий процесс |
| `dds.genre`, `dds.game_genre` | `dm.dim_genre`, `dm.bridge_game_genre` | Уникальная пара игра × жанр. Жанровый фильтр через EXISTS |
| `dds.developer`, `dds.game_developer` | `dm.bridge_market_developer` | Уникальная пара игра × разработчик. Имя для отчёта, ID для подсчёта |
| Цены `dds.game.price` | `dm.dim_price_segment`, FK в факте | Границы из Н1. NULL и отрицательная цена без сегмента |
| `dm.fact_review_daily` от Н4 | Раздел отзывов К5 | Сначала отобрать уникальные игры, затем суммировать счётчики по годам и диапазону UTC. Доля по сумме голосов |

Рефреш выполняется функцией `dm.refresh_market(date, expected_count)` в одной транзакции. Каталог должен быть полностью принят DDS. Ошибка числа строк останавливает публикацию. Сейчас поддерживается один снимок, поскольку жанры, разработчики и вспомогательные атрибуты в измерении описывают текущее состояние. Для нескольких снимков потребуется версия мостов и измерений. Точную дату снимка или соглашение о маркировке месяца подтверждает команда.

Контракт чтения — `dm.market_games(date, release_year, genre_key, price_segment_key)`. NULL фильтра означает все значения. Контракт сохраняет одно значение на AppID, включая игры без жанра. [SQL отчёта](../dashboard/market_report.sql) использует этот набор для независимых группировок по релизам, жанрам, ценам и данным Н4. Логика времени игры описана в [К1](K1_requirements_metrics.md). Для переноса средней из Н4 потребуется число валидных наблюдений, а для медианы — исходное распределение.
