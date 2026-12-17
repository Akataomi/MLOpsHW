# NimbusDesk — LLM-агент технической поддержки

Сервис технической поддержки с поиском по базе знаний (RAG), долговременной памятью, потоковой передачей ответов и возможностью создания обращений.

## Стек

- Python, Starlette
- PostgreSQL, pgvector
- LLaMA 7B, MiniLM
- Docker Compose

## Требования

- Python 3.10+
- Docker Compose
- NVIDIA GPU с поддержкой CUDA 12.4
- Рекомендуется 16 ГБ видеопамяти, 32 ГБ оперативной памяти и 35 ГБ свободного места на диске.

При первом запуске модели автоматически скачиваются с Hugging Face.

## Запуск

Все команды выполняются из директории `03_realtime_chat_rag`.

```bash
make env
make up
make seed
make health
```

Файл `.env` создаётся автоматически. Пример переменных окружения приведён в `.env.example`.

### Запуск без Make (PowerShell)

```powershell
python tools/env.py
docker compose --profile gpu up -d --build --wait
docker compose exec -T agent python -m nimbus.ops seed
docker compose exec -T agent python -m nimbus.ops health
```

Просмотр трасс доступен по адресу http://127.0.0.1:8000/.

### Пример запроса

```bash
docker compose exec -T agent python -m nimbus.ops chat "Какой у нас текущий тариф?" --dialog demo
```

## Тестирование

Автоматические тесты без GPU:

```bash
make test
```

Проверка Docker, PostgreSQL и переключения конфигураций без GPU:

```bash
python tools/check_docker.py
```

Проверка сохранённых результатов:

```bash
python tools/submission.py
```

## Оценка качества и нагрузочное тестирование

```bash
make eval CONFIG=baseline
make eval CONFIG=candidate

make load CONFIG=baseline CONCURRENCY=1
make load CONFIG=baseline CONCURRENCY=4
make load CONFIG=baseline CONCURRENCY=8

python tools/summary.py results/rerun
```

Результаты повторных запусков сохраняются в `results/rerun/`.

## Остановка

```bash
make down
```

Для полного удаления контейнеров и томов проекта:

```bash
make clean
```

**Внимание:** `make clean` удаляет базу данных, историю диалогов, обращения и кеш моделей.

## Дополнительные материалы

- [Условие задания](ASSIGNMENT.md)
- [Отчёт](reports/REPORT.md)
- [Сценарий демонстрации](reports/DEMO.md)
- [Результаты экспериментов](results/summary.json)
- [Конфигурация моделей](conf/settings.json)