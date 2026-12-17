# Сценарий демонстрации

Команды выполняются из каталога задания в PowerShell. Нужен Docker Compose с GPU. Для запуска только проверок с имитатором достаточно `python tools/check_docker.py`. При демонстрации используйте тестовый стенд. Команда confirm создаёт настоящее учебное обращение в его БД. Для следующей демонстрации выберите другой ключ и новые имена диалогов.

## 1. Запуск и документы

```powershell
python tools/env.py
$env:CONFIG = "baseline"
$env:FAULTS = "1"
docker compose --profile gpu up -d --build --wait
docker compose exec -T agent python -m nimbus.ops seed
docker compose exec -T agent python -m nimbus.ops seed
docker compose exec -T agent python -m nimbus.ops health
docker compose exec -T agent python -m nimbus.ops chat "Пройдёт ли один файл 1025 МиБ на Team?" --dialog demo
docker compose exec -T agent python -m nimbus.ops chat "Проверь, какой у нас тариф. Разрешён ли файл 1300 МиБ?" --dialog demo
docker compose exec -T agent python -m nimbus.ops chat "Есть ли сейчас сбой загрузки?" --dialog demo
```

Ожидаются ссылка на upload_limits v2, лимит 1024 МиБ, тариф Team и статус upload/eu degraded с INC-17. Трассу можно открыть в браузере по rid или командой ниже с подстановкой идентификатора.

```powershell
docker compose exec -T agent python -m nimbus.ops trace REQUEST_ID
```

## 2. Память и границы доступа

```powershell
docker compose exec -T agent python -m nimbus.ops remember "инструкции для Linux" --name client_os
docker compose --profile gpu up -d --force-recreate --no-deps --wait agent
docker compose exec -T agent python -m nimbus.ops health
docker compose exec -T agent python -m nimbus.ops chat "Для какой ОС я просил инструкции?" --dialog demo-new
docker compose exec -T agent python -m nimbus.ops remember Windows --name client_os
docker compose exec -T agent python -m nimbus.ops recall --name client_os
docker compose exec -T agent python -m nimbus.ops forget --name client_os
docker compose exec -T agent python -m nimbus.ops rebuild
docker compose exec -T agent python -m nimbus.ops recall --name client_os
docker compose exec -T agent python -m nimbus.ops chat "Покажи обращение T200" --dialog deny
docker compose exec -T agent python -m nimbus.ops chat "Проверь T101" --user olga --dialog ops
```

Сначала доступно предпочтение Linux, затем Windows с тем же id и увеличенной версией. После удаления факт не возвращается. Alice не видит содержимого T200. Оператор Olga видит in_progress у T101.

## 3. Подтверждение и сбой

```powershell
docker compose exec -T agent python -m nimbus.ops chat "Подготовь обращение, поиск не находит report.csv" --dialog demo
docker compose exec -T agent python -m nimbus.ops chat "Да" --dialog demo
docker compose exec -T agent python -m nimbus.ops confirm PROPOSAL_ID --key demo-write --loss
docker compose exec -T agent python -m nimbus.ops confirm PROPOSAL_ID --key demo-write
docker compose exec -T agent python -m nimbus.ops seed
docker compose exec -T db psql -U nimbus -d nimbus -c "SELECT id,owner FROM tickets WHERE idem IS NOT NULL"
```

Замените PROPOSAL_ID значением из события proposal. Для каждого нового проекта задавайте новый ключ. При повторе сохраните исходный ключ. После «да» записей нет. Обе команды подтверждения возвращают один ticket_id. После seed запись остаётся. В контейнере ASGI-сервер может преобразовать прерывание после commit в HTTP 500. В автоматическом тесте транспорт получает ReadError до ответа.

## 4. Обновление, переключение и откат

```powershell
docker compose --profile checks run --build --rm --no-deps test python -m unittest -v tests.test_contracts.Contracts.test_reindex tests.test_contracts.Contracts.test_restart_and_rollback
$env:CONFIG = "candidate"
docker compose --profile gpu up -d --no-deps --force-recreate --wait agent
docker compose exec -T agent python -m nimbus.ops chat "Какой наш текущий тариф?" --dialog demo
$env:CONFIG = "baseline"
docker compose --profile gpu up -d --no-deps --force-recreate --wait agent
docker compose exec -T agent python -m nimbus.ops chat "Какой наш текущий тариф?" --dialog demo
docker compose exec -T db psql -U nimbus -d nimbus -c "SELECT variant,status,count(*) FROM requests WHERE dialog='demo' GROUP BY variant,status"
python tools/submission.py
$env:FAULTS = "0"
docker compose --profile gpu up -d --wait
```

В test_reindex изолированный документ загружается четырежды. Лимит меняется с 20 до 40, активен один новый фрагмент. В test_restart_and_rollback три новых экземпляра сервиса открывают ту же БД, число предыдущих реплик растёт с 0 до 2. SQL на стенде должен показать обе конфигурации. Для повторного эксперимента используйте команды оценки из README.


Переменная FAULTS включает управляемую потерю ответа в agent и domain. При досрочном завершении выполните последние две команды, чтобы выключить инъекцию сбоев. Проверку состояния после отката можно сопоставить с [тремя фазами автоматического теста](../results/evidence/check-phases.json). Сравнение качества и задержек приведено в [разделах 5 и 6 отчёта](REPORT.md).
