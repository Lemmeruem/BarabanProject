-- ============================================================================
-- Н1. Инициализация базы данных Steam DWH
-- ----------------------------------------------------------------------------
-- Создаёт слои хранилища и служебные роли.
--   raw — исходные данные "как есть" (все поля TEXT)
--   ods — типизированные и очищенные данные
--   dds — интегрированная детальная модель (нормализованные сущности)
--   dm  — аналитические витрины (звезда)
--
-- Пароли ролей ниже — ТОЛЬКО для локальной разработки. Перед защитой/деплоем
-- их нужно заменить (или выдавать через секреты, а не хранить в SQL).
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS dds;
CREATE SCHEMA IF NOT EXISTS dm;

COMMENT ON SCHEMA raw IS 'RAW: данные из steam_unified.parquet без преобразований, все поля TEXT';
COMMENT ON SCHEMA ods IS 'ODS: типизация, очистка, дедупликация не выполняется';
COMMENT ON SCHEMA dds IS 'DDS: интегрированная детальная модель, дедупликация и нормализация';
COMMENT ON SCHEMA dm IS 'DM: аналитические витрины по схеме "звезда"';

-- ----------------------------------------------------------------------------
-- Роли
-- ----------------------------------------------------------------------------
DO $$
DECLARE
    db_name TEXT := current_database();
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'steam_loader') THEN
        EXECUTE 'CREATE ROLE steam_loader LOGIN PASSWORD ''loader_dev_password''';
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'steam_bi') THEN
        EXECUTE 'CREATE ROLE steam_bi LOGIN PASSWORD ''bi_dev_password''';
    END IF;

    EXECUTE format('GRANT CONNECT ON DATABASE %I TO steam_loader, steam_bi', db_name);
END
$$;

COMMENT ON ROLE steam_loader IS 'Загрузчик Л3 и преобразования Н3: запись в RAW/ODS/DDS/DM';
COMMENT ON ROLE steam_bi IS 'BI-инструмент: только чтение витрин DM';

ALTER ROLE steam_loader SET timezone = 'UTC';
ALTER ROLE steam_bi SET timezone = 'UTC';

-- ----------------------------------------------------------------------------
-- Права: загрузчик/преобразования
-- ----------------------------------------------------------------------------
GRANT USAGE ON SCHEMA raw, ods, dds, dm TO steam_loader;

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE
    ON ALL TABLES IN SCHEMA raw, ods, dds, dm TO steam_loader;

GRANT USAGE, SELECT
    ON ALL SEQUENCES IN SCHEMA raw, ods, dds, dm TO steam_loader;

ALTER DEFAULT PRIVILEGES IN SCHEMA raw, ods, dds, dm
    GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO steam_loader;

ALTER DEFAULT PRIVILEGES IN SCHEMA raw, ods, dds, dm
    GRANT USAGE, SELECT ON SEQUENCES TO steam_loader;

-- ----------------------------------------------------------------------------
-- Права: BI (только чтение витрин)
-- ----------------------------------------------------------------------------
GRANT USAGE ON SCHEMA dm TO steam_bi;
GRANT SELECT ON ALL TABLES IN SCHEMA dm TO steam_bi;

ALTER DEFAULT PRIVILEGES IN SCHEMA dm
    GRANT SELECT ON TABLES TO steam_bi;
