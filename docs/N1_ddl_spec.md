# Спецификация DDL хранилища Steam DWH (Этап Н1)

*Артефакты: docker-compose.yml, sql/00_init.sql, 10_raw.sql, 20_ods.sql, 30_dds.sql, 40_dm.sql  |  Проверка: контейнер healthy, 21 таблица, 72/72 колонки Parquet*

## 1. Зафиксированные проектные решения

- **Четыре слоя с разными контрактами:** RAW хранит данные как есть, ODS типизирует, DDS интегрирует и дедуплицирует, DM агрегирует в звёзды. Любой слой можно пересобрать из предыдущего.
- **RAW — одна таблица-зеркало Parquet:** 72 бизнес-колонки плюс load_id, loaded_at и source_file. Все бизнес-поля TEXT: RAW не падает на формате и не теряет строки, типизация вынесена в ODS.
- **ODS разделён по типу записи:** ods.games (PK appid) и ods.reviews (PK row_seq). Дубли recommendationid (46 063 в выборке Л2) сохраняются: дедупликация — правило DDS, а не ODS.
- **DDS — нормализованная модель 3НФ (10 таблиц):** игры, отзывы, разработчики, издатели, жанры, теги и связи M:N. История SCD2 не создаётся: в источнике нет истории изменений каталога (требование Н2).
- **Правило дедупликации отзывов:** ROW_NUMBER() OVER (PARTITION BY recommendationid ORDER BY updated_at DESC NULLS LAST, created_at DESC) = 1. Правило требует подтверждения на этапе К2.
- **«Осиротевшие» appid не теряются:** для appid из отзывов, отсутствующих в каталоге, создаётся заглушка dds.game с is_catalog = false и названием из поля game отзыва.
- **Разбор Python-структур:** developers, publishers и genres раскладываются в M:N-справочники; tags — в dds.tag с весом голосов; пустой tags '[]' трактуется как пустой словарь, а не ошибка.
- **DM — две звезды:** рынок (игра × дата снимка каталога) и отзывы (дата × игра × язык). Мост bridge_game_genre предотвращает удвоение итогов у игр с несколькими жанрами.
- **Права по принципу минимальных привилегий:** steam — владелец и миграции, steam_loader — запись во все слои, steam_bi — только SELECT на схему dm.
- **Порт 5433 и том baraban_pgdata:** локальный PostgreSQL 18 занимает 5432; SQL-файлы применяются автоматически только при первом создании тома.

## 2. Характеристики среды

| Параметр | Значение |
|---|---|
| СУБД | PostgreSQL 17 (образ postgres:17-alpine) |
| Контейнер | baraban-postgres, restart: unless-stopped |
| Порт | 5433 -> 5432 (5432 занят локальным PostgreSQL 18) |
| База данных | steam_dwh, владелец steam |
| Том | baraban_pgdata |
| Init-скрипты | sql/00_init.sql, 10_raw.sql, 20_ods.sql, 30_dds.sql, 40_dm.sql (5 файлов) |
| Схемы | raw, ods, dds, dm |
| Таблиц | 21 (1 RAW + 2 ODS + 10 DDS + 8 DM) |
| Роли | steam_loader, steam_bi (+ владелец steam) |
| Колонок RAW | 75 (72 колонки Parquet + load_id, loaded_at, source_file) |
| Календарь dm.dim_date | 9 973 дня (2003-09-12 .. 2030-12-31) |
| Ценовые сегменты | 6 (free, 0-5, 5-10, 10-20, 20-50, 50+) |

## 3. Архитектура слоёв

| Слой | Гранулярность | Пишет | Читает | Содержимое |
|---|---|---|---|---|
| raw | строка Parquet (row_seq) | steam_loader | steam_loader | 72 колонки как TEXT + тех. поля |
| ods | appid / row_seq | steam_loader | steam_loader | типизация, дубли сохранены |
| dds | бизнес-ключи (appid, recommendationid) | steam_loader | steam_loader | 3НФ, дедупликация, M:N |
| dm | звёзды (игра × дата, дата × игра × язык) | steam_loader | steam_bi | витрины для BI |

## 4. Состав объектов (21 таблица)

| Слой | Объект | Ключ / зерно | Назначение |
|---|---|---|---|
| RAW | raw.steam_unified | row_seq | Сырые game/review в одной таблице, все бизнес-поля TEXT |
| ODS | ods.games | appid | Типизированный каталог игр (94 948 строк) |
| ODS | ods.reviews | row_seq | Типизированные отзывы (14 805 434 строки, дубли сохранены) |
| DDS | dds.game | appid | Каталог + заглушки для осиротевших appid (is_catalog = false) |
| DDS | dds.review | recommendationid | Отзывы после дедупликации по updated_at/created_at |
| DDS | dds.developer | developer_id | Справочник разработчиков (UNIQUE name) |
| DDS | dds.game_developer | appid × developer_id | Связь M:N игры и разработчики |
| DDS | dds.publisher | publisher_id | Справочник издателей (UNIQUE name) |
| DDS | dds.game_publisher | appid × publisher_id | Связь M:N игры и издатели |
| DDS | dds.genre | genre_id | Справочник жанров (UNIQUE name) |
| DDS | dds.game_genre | appid × genre_id | Связь M:N игры и жанры |
| DDS | dds.tag | tag_id | Справочник тегов (UNIQUE name) |
| DDS | dds.game_tag | appid × tag_id | Связь M:N игры и теги + вес голосов |
| DM | dm.dim_date | date_key (YYYYMMDD) | Календарь, заполняется dm.fill_dim_date() |
| DM | dm.dim_price_segment | price_segment_key | 6 ценовых сегментов, засеяны при инициализации |
| DM | dm.dim_game | game_key / appid | Измерение игр: appid -> суррогатный ключ |
| DM | dm.dim_genre | genre_key | Измерение жанров для витрины рынка |
| DM | dm.dim_language | language_key | Измерение языков отзывов |
| DM | dm.bridge_game_genre | game_key × genre_key | Мост M:N, защита от удвоения итогов |
| DM | dm.fact_market_snapshot | game_key × snapshot_date_key | Снимок рынка: цена, владельцы, оценки, онлайн |
| DM | dm.fact_review_daily | date_key × game_key × language_key | Динамика отзывов: счётчики, playtime, голоса |

## 5. Карта полей Parquet -> RAW -> ODS -> DDS

| # | Колонка Parquet | RAW | ODS | DDS | Примечание |
|---|---|---|---|---|---|
| 1 | row_seq | BIGINT | BIGINT | — | Сквозной номер строки Parquet; ключ возобновления загрузки |
| 2 | record_type | TEXT | — | — | game/review; определяет ветку загрузки |
| 3 | appid | TEXT | INTEGER | game.appid / review.appid | Общий ключ связи; в отзывах может отсутствовать в каталоге |
| 4 | event_ts | TEXT | TIMESTAMP | game.release_date / review.created_at | Унифицированная метка: релиз игры или дата отзыва |
| 5 | name | TEXT | TEXT | game.name | Название игры в каталоге |
| 6 | release_date | TEXT | DATE | game.release_date | Дата релиза |
| 7 | required_age | TEXT | INTEGER | game.required_age | Возрастной рейтинг |
| 8 | price | TEXT | NUMERIC(10,2) | game.price | Цена в USD, 0.0 для бесплатных |
| 9 | dlc_count | TEXT | INTEGER | game.dlc_count | Количество DLC |
| 10 | detailed_description | TEXT | TEXT | game.detailed_description | Подробное описание (HTML/текст) |
| 11 | about_the_game | TEXT | TEXT | game.about_the_game | Раздел «Об игре» |
| 12 | short_description | TEXT | TEXT | game.short_description | Краткое описание |
| 13 | reviews | TEXT | TEXT | game.press_reviews | Цитаты прессы; переименовано, чтобы не путать с отзывами |
| 14 | header_image | TEXT | TEXT | game.header_image | URL обложки |
| 15 | website | TEXT | TEXT | game.website | Официальный сайт |
| 16 | support_url | TEXT | TEXT | game.support_url | URL поддержки |
| 17 | support_email | TEXT | TEXT | game.support_email | Email поддержки |
| 18 | windows | TEXT | BOOLEAN | game.is_windows | Поддержка Windows |
| 19 | mac | TEXT | BOOLEAN | game.is_mac | Поддержка macOS |
| 20 | linux | TEXT | BOOLEAN | game.is_linux | Поддержка Linux |
| 21 | metacritic_score | TEXT | INTEGER | game.metacritic_score | Оценка Metacritic (0 при отсутствии) |
| 22 | metacritic_url | TEXT | TEXT | game.metacritic_url | URL страницы Metacritic |
| 23 | achievements | TEXT | INTEGER | game.achievements | Количество достижений |
| 24 | recommendations | TEXT | INTEGER | game.recommendations | Счётчик рекомендаций каталога |
| 25 | notes | TEXT | TEXT | game.notes | Предупреждения о контенте |
| 26 | supported_languages | TEXT | TEXT | game.supported_languages | Языки интерфейса (Python-список) |
| 27 | full_audio_languages | TEXT | TEXT | game.full_audio_languages | Языки озвучки (Python-список) |
| 28 | packages | TEXT | TEXT | game.packages | Пакеты/издания и цены |
| 29 | developers | TEXT | TEXT | dds.developer + dds.game_developer | Python-список разбирается в M:N |
| 30 | publishers | TEXT | TEXT | dds.publisher + dds.game_publisher | Python-список разбирается в M:N |
| 31 | categories | TEXT | TEXT | game.categories | Категории/функции Steam |
| 32 | genres | TEXT | TEXT | dds.genre + dds.game_genre | Python-список разбирается в M:N |
| 33 | screenshots | TEXT | TEXT | game.screenshots | URL скриншотов |
| 34 | movies | TEXT | TEXT | game.movies | URL трейлеров |
| 35 | user_score | TEXT | INTEGER | game.user_score | Пользовательский рейтинг |
| 36 | score_rank | TEXT | DOUBLE PRECISION | game.score_rank | Ранг оценки (99.96% NULL) |
| 37 | positive | TEXT | INTEGER | game.positive | Положительные отзывы в каталоге |
| 38 | negative | TEXT | INTEGER | game.negative | Отрицательные отзывы в каталоге |
| 39 | estimated_owners | TEXT | VARCHAR(64) | game.estimated_owners_raw (+min/max) | Строка 'min - max' разбирается на две границы |
| 40 | average_playtime_forever | TEXT | INTEGER | game.average_playtime_forever | Среднее время за всё время, минуты |
| 41 | average_playtime_2weeks | TEXT | INTEGER | game.average_playtime_2weeks | Среднее время за 2 недели, минуты |
| 42 | median_playtime_forever | TEXT | INTEGER | game.median_playtime_forever | Медианное время за всё время, минуты |
| 43 | median_playtime_2weeks | TEXT | INTEGER | game.median_playtime_2weeks | Медианное время за 2 недели, минуты |
| 44 | discount | TEXT | INTEGER | game.discount | Скидка 0..100% |
| 45 | peak_ccu | TEXT | INTEGER | game.peak_ccu | Пиковый одновременный онлайн |
| 46 | tags | TEXT | TEXT | dds.tag + dds.game_tag | Python-dict; пустое '[]' трактуется как {} |
| 47 | pct_pos_total | TEXT | INTEGER | game.pct_pos_total | Процент положительных за всё время |
| 48 | num_reviews_total | TEXT | INTEGER | game.num_reviews_total | Всего отзывов в каталоге |
| 49 | pct_pos_recent | TEXT | INTEGER | game.pct_pos_recent | Процент положительных недавних |
| 50 | num_reviews_recent | TEXT | INTEGER | game.num_reviews_recent | Недавних отзывов в каталоге |
| 51 | recommendationid | TEXT | BIGINT | review.recommendationid (PK) | Дедупликация: 46 063 дубля в выборке Л2 |
| 52 | game | TEXT | TEXT | review.game_name_raw | Fallback-название для осиротевших appid |
| 53 | author_steamid | TEXT | BIGINT | review.author_steamid | Точность потеряна в источнике (double > 2^53) |
| 54 | author_num_games_owned | TEXT | INTEGER | review.author_num_games_owned | Игр на аккаунте автора |
| 55 | author_num_reviews | TEXT | INTEGER | review.author_num_reviews | Отзывов у автора |
| 56 | author_playtime_forever | TEXT | INTEGER | review.author_playtime_forever | Время автора в игре, минуты |
| 57 | author_playtime_last_two_weeks | TEXT | INTEGER | review.author_playtime_last_two_weeks | Время за 2 недели, минуты |
| 58 | author_playtime_at_review | TEXT | INTEGER | review.author_playtime_at_review | Время на момент отзыва, минуты |
| 59 | author_last_played | TEXT | TIMESTAMP | review.author_last_played | Последний запуск; <= 0 заменено на NULL |
| 60 | language | TEXT | VARCHAR(32) | review.language | Язык отзыва |
| 61 | review | TEXT | TEXT | review.review_text | Полный текст отзыва |
| 62 | timestamp_created | TEXT | TIMESTAMP | review.created_at | Дата создания отзыва (UTC) |
| 63 | timestamp_updated | TEXT | TIMESTAMP | review.updated_at | Дата редактирования (UTC) |
| 64 | voted_up | TEXT | BOOLEAN | review.voted_up | true — рекомендую, false — нет |
| 65 | votes_up | TEXT | INTEGER | review.votes_up | Голоса «Полезно» |
| 66 | votes_funny | TEXT | BIGINT | review.votes_funny | Голоса «Забавно» |
| 67 | weighted_vote_score | TEXT | DOUBLE PRECISION | review.weighted_vote_score | Взвешенный рейтинг полезности |
| 68 | comment_count | TEXT | BIGINT | review.comment_count | Комментарии к отзыву |
| 69 | steam_purchase | TEXT | BOOLEAN | review.steam_purchase | Куплена напрямую в Steam |
| 70 | received_for_free | TEXT | BOOLEAN | review.received_for_free | Получена бесплатно |
| 71 | written_during_early_access | TEXT | BOOLEAN | review.written_during_early_access | Написана в раннем доступе |
| 72 | hidden_in_steam_china | TEXT | BOOLEAN | review.hidden_in_steam_china | Скрыта в Steam China |

## 6. Проверка DDL

| Проверка | Статус | Результат |
|---|---|---|
| Валидность docker-compose.yml | PASS | docker compose config -q — без ошибок |
| Запуск контейнера | PASS | baraban-postgres: Up (healthy) |
| Ошибки в логах инициализации | PASS | 0 совпадений ERROR/FATAL/syntax error |
| Создание схем | PASS | 4 схемы: raw, ods, dds, dm |
| Количество таблиц | PASS | 21 (1 + 2 + 10 + 8) |
| Колонки raw.steam_unified | PASS | 72/72 колонки Parquet совпали по именам + 3 технических |
| Роли и права | PASS | steam_loader пишет в RAW, steam_bi читает dm |
| Запрет BI на слой DDS | PASS | permission denied for schema dds |
| Заполнение dm.dim_date | PASS | 9 973 строки |
| Ценовые сегменты | PASS | 6 строк |
| INSERT/DELETE в RAW под steam_loader | PASS | выполнены и откатаны |

## 7. Запуск, подключение и контракты для смежных этапов

- **Запуск среды:** docker compose up -d; проверка docker compose ps; логи docker compose logs postgres. Повторный запуск не переприменяет SQL, пока существует том.
- **Подключение из pgAdmin:** host localhost, port 5433, database steam_dwh, user steam / steam_dev_password. Для загрузчика — steam_loader / loader_dev_password, для BI — steam_bi / bi_dev_password.
- **Полный сброс:** docker compose down -v && docker compose up -d. Команда удаляет том и применяет все init-скрипты заново.
- **Контракт для Л3:** COPY в raw.steam_unified с обязательным load_id; маршрутизация по record_type (game раньше review); чекпоинт по row_seq; повторный запуск пакета не должен создавать дубли.
- **Контракт для Н3:** ODS -> DDS: дедупликация recommendationid, разбор Python-списков и tags, заглушки dds.game для осиротевших appid, разбор estimated_owners на min/max.
- **Контракт для К3/К4:** витрины dm.fact_market_snapshot и dm.fact_review_daily; итоги по жанрам считать только через bridge_game_genre и COUNT(DISTINCT game_key).
- **Контракт для Н5:** индексы и партиционирование dds.review/fact_review_daily настраиваются после первого полного батча по результатам EXPLAIN ANALYZE.

## 8. Открытые вопросы для согласования

- **К2: 3НФ или Data Vault.** Текущая версия DDS — 3НФ. Если Кирилл выберет Data Vault, заменяются только dds-таблицы, контракты dm.* сохраняются.
- **Правило дедупликации recommendationid.** Сейчас приоритет updated_at DESC NULLS LAST, затем created_at DESC. Нужно подтвердить и при необходимости добавить tie-breaker по row_seq.
- **Имя осиротевшей игры.** Сейчас fallback из поля game отзыва. Альтернатива — 'Unknown'; решение влияет на BI-фильтры.
- **Границы ценовых сегментов.** free, 0-5, 5-10, 10-20, 20-50, 50+ — согласовать с метриками К1 и спецификацией витрины К3.
- **Дата снимка каталога.** Для snapshot_date_key нужна точная дата сбора каталога (март 2025) — уточнить у Льва.
- **Партиционирование.** Партиционировать ли dds.review и dm.fact_review_daily по годам created_at — решить после первого батча и замеров Н5.
- **Пароли ролей.** loader_dev_password и bi_dev_password — только для локальной разработки; перед защитой вынести в секреты.
