-- Арм'а table-polling: очередь с bigint-id и курсорной колонкой transaction_id,
-- состояние читателя и права ролей. Идемпотентно; выполняется от имени postgres
-- на primary (через HAProxy), подключённым к БД outbox.
--
-- ОТКЛОНЕНИЕ ОТ ТЗ: подход сознательно нарушает правило «SELECT-polling таблицы
-- запрещён» (01-db-publication.sql) — это и есть предмет сравнения бенчмарка.
-- Читатель ходит в таблицу по курсору (transaction_id, id) с отсечкой
-- pg_snapshot_xmin; слот и publication не используются.
--
-- Идентификатор — bigint, его выдаёт БД (GENERATED ALWAYS AS IDENTITY):
-- писатель id не передаёт и получает их из RETURNING уже после вставки
-- (для RETURNING требуется колоночный SELECT (id)).
-- Состояние читателя: три поля курсора + updated_at (сигнал свежести для алертов).

SELECT format('CREATE ROLE sys_poll_reader LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOINHERIT PASSWORD %L',
              :'sys_poll_reader_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'sys_poll_reader') \gexec

ALTER ROLE sys_poll_reader LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOINHERIT PASSWORD :'sys_poll_reader_password';

\connect outbox

GRANT CONNECT ON DATABASE outbox TO sys_poll_reader;
GRANT USAGE ON SCHEMA public TO sys_poll_reader;

-- ---------- Очередь арм'ы ----------

CREATE TABLE IF NOT EXISTS public.outbox_messages_polling (
    id             bigint       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic          varchar(255) NOT NULL,
    body           jsonb        NOT NULL,
    created_at     timestamptz  NOT NULL,
    transaction_id xid8         NOT NULL DEFAULT pg_current_xact_id()
);

-- Миграция уже существующей таблицы (идемпотентно): курсорная колонка.
ALTER TABLE public.outbox_messages_polling
    ADD COLUMN IF NOT EXISTS transaction_id xid8 NOT NULL DEFAULT pg_current_xact_id();

-- Единственный индекс, обслуживающий и фильтр отсечки, и порядок чтения.
CREATE INDEX IF NOT EXISTS ix_outbox_messages_polling_cursor
    ON public.outbox_messages_polling (transaction_id, id);

-- ---------- Состояние читателя ----------

CREATE TABLE IF NOT EXISTS public.outbox_polling_state (
    partition_id                  integer     PRIMARY KEY,
    last_processed_transaction_id xid8        NULL,
    last_processed_message_id     bigint      NULL,
    updated_at                    timestamptz NOT NULL DEFAULT now()
);

-- ---------- Права ----------

-- Писатель: INSERT без id + колоночный SELECT (id) для RETURNING id.
GRANT INSERT ON public.outbox_messages_polling TO sys_writer;
GRANT SELECT (id) ON public.outbox_messages_polling TO sys_writer;

-- Последовательность identity: имя резолвим, а не хардкодим (outbox_messages_polling_id_seq).
DO $$
DECLARE
    seq text;
BEGIN
    seq := pg_get_serial_sequence('public.outbox_messages_polling', 'id');
    IF seq IS NOT NULL THEN
        EXECUTE format('GRANT USAGE ON SEQUENCE %s TO sys_writer', seq);
    END IF;
END
$$;

-- Читатель арм'ы: SELECT очереди + чтение/запись состояния.
GRANT SELECT ON public.outbox_messages_polling TO sys_poll_reader;
GRANT SELECT, INSERT, UPDATE ON public.outbox_polling_state TO sys_poll_reader;
