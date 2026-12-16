# Nodkeys Bot v10.1

Nodkeys Bot — это All-in-One AI-ассистент в Telegram с E2E шифрованием, который заменяет 5+ ключевых приложений для продуктивности и жизни: Calendar, Todoist, Notion, Trello, Zenmoney, Bookmate, Podcasts и другие.

## Ключевые возможности

### Основные модули ("5 в 1")

1. **Умный календарь (Apple/Google Calendar)**
   - Полная синхронизация с iCloud/CalDAV
   - Управление встречами через естественный язык
   - Утренний брифинг и еженедельное ревью

2. **Задачи и привычки (Todoist-killer)**
   - 4 списка задач (сегодня, неделя, месяц, когда-нибудь)
   - Трекер привычек с геймификацией и статистикой
   - Интеграция с Apple Reminders

3. **Заметки и база знаний (Notion-killer)**
   - Сохранение идей, ссылок, статей
   - Личный дневник с хронографией
   - Интеграция с Apple Notes

4. **Проекты и Канбан (Trello-killer)**
   - Создание проектов и декомпозиция задач
   - Визуальная канбан-доска (To Do → In Progress → Done)
   - Управление приоритетами и прогрессом прямо в Telegram

5. **Финансовый трекер (Zenmoney-killer)**
   - Учет доходов и расходов по категориям
   - Установка месячных бюджетов с алертами
   - Генерация графиков (pie/bar) и финансовых отчетов

6. **Библиотека и Аудиокниги (Kindle/Bookmate)**
   - Поиск текстовых книг (Flibusta/Jackett)
   - Отправка EPUB прямо на Kindle
   - Поиск аудиокниг на RuTracker с fallback (до 5 источников)
   - Автоматическое скачивание и загрузка в S3 (параллельная загрузка, 8 потоков)
   - Встроенный аудиоплеер прямо в чате Telegram (Play/Prev/Next)
   - Поддержка файлов >49MB (отправка как документ)
   - Веб-плеер (Mini App) с полным списком файлов
   - Кэширование на S3 для мгновенного повторного доступа

### Новое в v10.0

7. **E2E шифрование (Zero-Knowledge)**
   - AES-256-GCM шифрование всех пользовательских данных
   - Ключ = PBKDF2-SHA256(user_id + APP_ENCRYPTION_SECRET, 150K итераций)
   - Никто (включая разработчика) не может прочитать данные пользователя

8. **Подписка (Telegram Stars + YooKassa)**
   - Free / Pro (299 RUB/150 Stars) / Pro+ (699 RUB/350 Stars)
   - Telegram Stars — работает в России через SberPay
   - YooKassa — прямые карточные платежи

9. **Onboarding и настройки**
   - Пошаговая настройка интеграций (календарь, Kindle, заметки)
   - Управление часовым поясом и предпочтениями

10. **Быстрые команды (iOS Shortcuts / Android)**
    - REST API для iOS Shortcuts и Android Tasker
    - 8 готовых команд: задачи, заметки, Kindle, книги, финансы, напоминания, дневник
    - Персональный API-токен для каждого пользователя

11. **Свой бот (Pro+)**
    - Подключение собственного Telegram бота
    - Бот работает от имени пользователя

### Новое в v10.1

12. **Личная библиотека (`/library`)**
    - Полка книг и аудиокниг с прогрессом чтения
    - Цели на год/месяц с визуальными прогресс-барами
    - Оценки, заметки к книгам, серия чтения
    - AI-рекомендации на основе истории
    - Статистика по жанрам и авторам

13. **AI-дневник (`/diary`)**
    - Вечерние промпты с вдумчивыми вопросами (21:00)
    - Трекинг настроения (5-балльная шкала) с анализом трендов
    - Журнал благодарностей
    - AI-инсайты о паттернах поведения
    - Еженедельные/месячные отчёты настроения

14. **Семейный доступ (`/family`)**
    - Создание семейной группы, приглашение участников
    - Общие списки покупок/дел (совместное редактирование)
    - Назначение семейных задач
    - Общие семейные события
    - Лента активности

15. **Подкасты (`/podcast`)**
    - Поиск подкастов через iTunes API
    - Подписки с уведомлениями о новых эпизодах
    - Стриминг эпизодов прямо в Telegram
    - Очередь и история прослушивания

16. **Голосовой ассистент (`/voice`)**
    - Text-to-Speech (OpenAI TTS, 6 голосов)
    - Транскрибация голосовых сообщений (Whisper)
    - Настраиваемый голос и скорость
    - Умный ответ: короткие — текстом, длинные — голосом

17. **Годовой обзор (`/review`)**
    - Spotify Wrapped-стиль годового обзора
    - Статистика чтения, привычек, настроения
    - AI-генерация нарративных инсайтов

18. **Notion/Obsidian синхронизация (`/sync`)**
    - Экспорт дневника в Notion
    - Экспорт библиотеки в Notion
    - Obsidian-совместимый Markdown экспорт (ZIP)

19. **Умные напоминания (Smart Reminders)**
    - AI анализирует фото/документы и предлагает напоминания
    - Распознавание билетов, расписаний, рецептов
    - Проактивные предложения из контекста разговора

## Команды

| Команда | Описание |
|---------|----------|
| `/start` | Приветствие и информация |
| `/settings` | Настройки и интеграции |
| `/subscribe` | Управление подпиской |
| `/shortcuts` | Быстрые команды для телефона |
| `/today` | События на сегодня |
| `/week` | События на неделю |
| `/habits` | Трекер привычек |
| `/remind` | Напоминания |
| `/projects` | Канбан-доска проектов |
| `/finance` | Финансовый дашборд |
| `/book` | Поиск книги |
| `/audiobook` | Поиск аудиокниги |
| `/library` | Личная библиотека |
| `/diary` | AI-дневник |
| `/family` | Семейный доступ |
| `/podcast` | Подкасты |
| `/voice` | Голосовой ассистент |
| `/review` | Годовой обзор |
| `/sync` | Notion/Obsidian синхронизация |
| `/help` | Справка |

## API Endpoints

| Endpoint | Method | Описание |
|----------|--------|----------|
| `/health` | GET | Статус бота (версия, uptime) |
| `/api/shortcuts/list` | GET | Список доступных быстрых команд |
| `/api/shortcut` | POST | Выполнить команду (Bearer auth) |
| `/audiobook/player` | GET | Веб-плеер аудиокниг |
| `/audiobook/api/files` | GET | API файлов аудиокниги |

## Установка и запуск

### Docker (рекомендуется)

```bash
git clone https://github.com/sileade/nodkeys-calendar-bot.git
cd nodkeys-calendar-bot
cp .env.example .env
# Заполните .env
docker compose up -d --build
```

### Локально

```bash
pip install -r requirements.txt
python bot.py
```

### Переменные окружения

Основные:
- `TELEGRAM_BOT_TOKEN` — токен бота от @BotFather
- `TELEGRAM_CHAT_ID` — ID чата
- `OPENAI_API_KEY` — ключ OpenAI API (GPT-4.1 + TTS + Whisper)
- `APP_ENCRYPTION_SECRET` — секрет для E2E шифрования (обязателен!)

Опциональные:
- `YOOKASSA_PROVIDER_TOKEN` — токен YooKassa для карточных платежей
- `ICLOUD_USERNAME` / `ICLOUD_PASSWORD` — CalDAV
- `S3_ENDPOINT` / `S3_ACCESS_KEY` / `S3_SECRET_KEY` — хранилище аудиокниг
- `QBITTORRENT_URL` — для скачивания торрентов
- `NOTION_API_KEY` — Notion Integration Token

Полный список — в `.env.example`.

## Зависимости

- `python-telegram-bot` — Telegram Bot API
- `openai` — GPT-4.1, TTS, Whisper
- `cryptography` — AES-256-GCM, PBKDF2
- `httpx` — HTTP клиент
- `boto3` — S3 storage
- `caldav` — CalDAV синхронизация
- `beautifulsoup4` — парсинг
- `matplotlib` — графики
- `calibre` — конвертация книг (в Docker)
- `ffmpeg` — обработка аудио (в Docker)

## Структура проекта

```
├── bot.py                # Основной файл бота (все handlers, AI routing, scheduler)
├── crypto.py             # E2E шифрование (AES-256-GCM, PBKDF2)
├── user_store.py         # Профили, настройки, подписки
├── subscription.py       # Платежи (Stars + YooKassa)
├── onboarding.py         # Onboarding и /settings
├── shortcuts_api.py      # REST API для быстрых команд
├── user_bots.py          # Подключение своих ботов (Pro+)
├── smart_reminders.py    # AI-powered умные напоминания
├── library.py            # Личная библиотека с прогрессом
├── diary.py              # AI-дневник с трекингом настроения
├── family.py             # Семейный доступ (списки, задачи, события)
├── yearly_review.py      # Годовой обзор (Wrapped-стиль)
├── voice_assistant.py    # Голосовой ассистент (TTS/STT)
├── podcasts.py           # Подкасты (поиск, подписки, стриминг)
├── notion_sync.py        # Notion/Obsidian экспорт и синхронизация
├── kindle_handler.py     # Kindle: конвертация и отправка
├── ical_proxy.py         # iCal прокси для виджетов
├── audiobook_player.html # Веб-плеер аудиокниг
├── Dockerfile            # Docker образ
├── requirements.txt      # Python зависимости
└── .env.example          # Шаблон переменных окружения
```

## Changelog

### v10.1 (2026-05-04)
- **Библиотека**: Личная полка книг/аудиокниг с целями, прогрессом и AI-рекомендациями
- **AI-дневник**: Вечерние промпты, трекинг настроения, AI-инсайты
- **Семья**: Общие списки, задачи, события, приглашения
- **Подкасты**: Поиск (iTunes), подписки, стриминг в Telegram
- **Голос**: TTS/STT через OpenAI, 6 голосов, настраиваемая скорость
- **Годовой обзор**: Spotify Wrapped-стиль с AI-нарративом
- **Notion/Obsidian**: Экспорт дневника и библиотеки
- **Умные напоминания**: AI анализ фото/документов → предложения
- **Исправлено**: Magnet fallback (до 5 источников), большие файлы >49MB, кнопка "Загрузить ещё"

### v10.0 (2026-05-03)
- **E2E шифрование**: AES-256-GCM, PBKDF2 key derivation, zero-knowledge
- **Подписка**: Telegram Stars + YooKassa, 3 тарифа (Free/Pro/Pro+)
- **Onboarding**: /settings, пошаговая настройка интеграций
- **Shortcuts API**: REST API для iOS Shortcuts и Android Tasker
- **Свой бот**: Pro+ пользователи могут подключить свой Telegram бот
- **Новые модули**: crypto.py, user_store.py, subscription.py, onboarding.py, shortcuts_api.py, user_bots.py

### v9.15 (2026-05-03)
- Кнопка "Скачать одним файлом" (merge аудио через ffmpeg)
- Кнопка "Следующая глава" под каждым аудиосообщением

### v9.11 (2026-05-03)
- Auto-preload: при нажатии Play отправляется текущая + следующая глава
- Кнопки Play/Prev/Next под сообщением с аудиокнигой

### v9.10 (2026-05-03)
- Inline кнопки управления плеером (Play/Prev/Next) прямо в чате
- Веб-плеер через URL-кнопку (вместо WebApp)

### v9.8 (2026-05-02)
- Параллельная загрузка на S3 (8 потоков, ThreadPoolExecutor)
- Ускорение загрузки в ~8 раз

### v9.0 (2026-05-01)
- Проекты и Канбан-доска
- Финансовый трекер с графиками
- Трекер привычек

## License

MIT

<!-- audit-2026-12-16:start -->
## 🔎 Состояние репозитория (аудит 16.12.2026)

| Параметр | Значение |
|---|---|
| Статус | Рабочий проект: Telegram-бот Nodkeys v10.1 (календарь iCloud CalDAV, Kindle, книги/аудиокниги, дневник, семья, подписки); репозиторий **публичный** |
| Стек | Python (17), HTML (1) |
| Объём | 25 файлов, ~15623 строк кода |
| CI | GitHub Actions не настроены. |

### Исправлено в рамках ревью

- `bot.py`: исправлены 7 вызовов несуществующих функций (`NameError` при каждом использовании соответствующих AI-инструментов):
- — `search_events` → алиас на существующий `search_events_by_title` (поиск события для редактирования/удаления);
- — `reschedule_event` реализован через CalDAV: перенос даты/времени с сохранением длительности, переименование, корректная работа с событиями «на весь день»;
- — `send_url_to_kindle` реализован поверх существующих `url_to_epub` и `kindle_handler.send_email_to_kindle` (первое настроенное устройство);
- — `_web_search` реализован через DuckDuckGo HTML (без API-ключа), результаты экранируются для HTML-разметки Telegram;
- — `_get_server_status`, `_manage_container`, `_run_server_command` теперь возвращают понятное сообщение «не подключено»: выполнение shell/Docker-команд из чат-бота намеренно не реализовано (риск удалённого выполнения команд).
- `kindle_handler.py`: удалён реальный Kindle-адрес человека, стоявший значением по умолчанию `KINDLE_EMAIL` (персональные данные в публичном репозитории).
- Удалён закоммиченный `__pycache__/`, обновлён `.gitignore`.

### Известные проблемы и рекомендации

- `bot.py` — 9 900 строк в одном файле: стоит разнести по модулям (`calendar/`, `kindle/`, `books/`, `ai_tools/`).
- Ruff: 98 неиспользуемых импортов (F401), 7 неиспользуемых переменных (F841), 6 жёстко заданных путей `/tmp` (S108) — на работу не влияет.
- Для `reschedule_event` нет тестов; стоит проверить на реальном календаре iCloud перед релизом.
- Секреты (`CLAUDE_API_KEY`, `ICLOUD_PASSWORD`, `RUTRACKER_PASSWORD`, `S3_*` и др.) читаются только из окружения — это правильно; держите `.env` вне репозитория.

### Безопасность

- В HEAD секретов не найдено. Kindle-адрес и пароль почты, которые раньше лежали в соседнем форке `send-to-kindle-telegram-bot`, остаются в истории git — смените пароль приложения почты.

### Переменные окружения

Переменные, которые читает код (найдены автоматически; значения — в `.env`, в репозиторий не коммитить):

- **ALLOWED**: `ALLOWED_CHAT_IDS`
- **APP**: `APP_ENCRYPTION_SECRET`
- **CALDAV**: `CALDAV_URL`
- **CALENDAR**: `CALENDAR_FAMILY`, `CALENDAR_REMINDERS`, `CALENDAR_WORK`
- **CLAUDE**: `CLAUDE_API_KEY`, `CLAUDE_MODEL`, `CLAUDE_PROXY_URL`
- **DATA**: `DATA_DIR`
- **FLIBUSTA**: `FLIBUSTA_BASE_URL`, `FLIBUSTA_PROXY_URL`
- **GITHUB**: `GITHUB_TOKEN`
- **GROUP**: `GROUP_USERS`
- **ICLOUD**: `ICLOUD_PASSWORD`, `ICLOUD_USERNAME`
- **JACKETT**: `JACKETT_API_KEY`
- **KINDLE**: `KINDLE_BOOKS_DB`, `KINDLE_BOOKS_STORAGE`, `KINDLE_DEVICES`, `KINDLE_EMAIL`, `KINDLE_EMAIL_FROM`, `KINDLE_EMAIL_PASSWORD`, `KINDLE_SMTP_HOST`, `KINDLE_SMTP_PORT`, `KINDLE_TMP_DIR`
- **OPENAI**: `OPENAI_API_KEY`
- **QBITTORRENT**: `QBITTORRENT_URL`
- **RUTRACKER**: `RUTRACKER_BASE_URL`, `RUTRACKER_LOGIN`, `RUTRACKER_PASSWORD`
- **S3**: `S3_ACCESS_KEY`, `S3_BOOKS_BUCKET`, `S3_BUCKET`, `S3_ENDPOINT`, `S3_ENDPOINT_URL`, `S3_SECRET_KEY`
- **SMTP**: `SMTP_PASSWORD`
- **TELEGRAM**: `TELEGRAM_BASE_URL`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `TELEGRAM_PROXY_URL`
- **TIMEZONE**: `TIMEZONE`
- **USERS**: `USERS_FILE`
- **YOOKASSA**: `YOOKASSA_PROVIDER_TOKEN`

Шаблон: `.env.example` → скопируйте в `.env` и заполните.

<!-- audit-2026-12-16:end -->
