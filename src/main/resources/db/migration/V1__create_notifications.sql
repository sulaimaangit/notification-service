create table recipients (
    user_id     varchar(80)  primary key,
    email       varchar(254) not null,
    muted_types text[]       not null default '{}'
);

create table notifications (
    id          uuid primary key default gen_random_uuid(),
    -- Chosen by the sender. Unique, so the same event sent twice becomes one notification.
    event_id    varchar(80) not null unique,
    user_id     varchar(80) not null references recipients,
    type        varchar(60) not null,
    data        jsonb       not null,
    status      varchar(10) not null default 'PENDING'
                check (status in ('PENDING', 'SENT', 'SKIPPED', 'FAILED')),
    attempts    integer     not null default 0,
    last_error  text,
    created_at  timestamptz not null default now(),
    finished_at timestamptz
);

create index notifications_failed on notifications (created_at) where status = 'FAILED';

-- Messages that still have to reach Kafka. Written in the same transaction as the
-- notification, so there is never one without the other.
create table outbox (
    id              bigint generated always as identity primary key,
    notification_id uuid not null references notifications
);
