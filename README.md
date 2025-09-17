# binance-ws-metrics

Асинхронный сервис для подписки на 5 пар Binance через WebSocket и сбора метрик.

## Запуск
pip install -r requirements.txt
uvicorn main:app --reload

## Эндпоинты
/health — проверка статуса соединений и свежести данных
/metrics — метрики по каждой паре (data_messages_total, data_lag_seconds, reconnects_total, errors_total)

## Мок-режим
Для локального теста можно выставить USE_MOCK = True в main.py — сервис будет генерировать фейковые данные.

## Пример запроса
curl http://localhost:8000/metrics
