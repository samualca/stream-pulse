# StreamPulse

HTTP-сервис на Go принимает поток метрик, оценивает отклонение RPS по предыдущим 50 событиям и вычисляет прогноз для следующего события. Redis хранит общее окно каждого потока и кэш результатов между репликами. Сервис экспортирует технические метрики в Prometheus, два дашборда Grafana показывают трафик, масштабирование и аномалии.

## API

| Метод | Путь | Результат |
|---|---|---|
| POST | /metrics?stream=sensor01 | Принять timestamp (RFC 3339), CPU в процентах и неотрицательный RPS, вернуть анализ события |
| GET | /analyze?stream=sensor01 | Получить результат последнего события; режим кэша указан в заголовке X-Analysis-Cache |
| GET | /analyze?stream=sensor01&cache=off | Пересчитать тот же результат непосредственно из окна |
| GET | /metrics | Экспозиция Prometheus |
| GET | /ready и /live | Проверка готовности с Redis и проверка живости внутри кластера |

События упорядочены по принятию команд Redis внутри одного потока. Первые 50 событий заполняют окно. Поле `forecast_rps` — среднее предыдущих значений, `next_forecast_rps` включает текущее событие. `ready=true` означает, что для оценки доступны 50 предыдущих наблюдений. Аномалия — абсолютное отклонение больше двух стандартных отклонений. При нулевой дисперсии любое отличие от постоянного значения даёт аномалию, z-score возвращается как null.

## Развёртывание

Понадобятся Docker, Go 1.25+, Helm 3, kubectl и Minikube. Для новой двухузловой среды:

```sh
minikube start -p pulse-lab --driver=docker --nodes=2 --cpus=3 --memory=3600
MINIKUBE_PROFILE=pulse-lab bash scripts/deploy.sh
```

Скрипт загружает локальный образ в Minikube. В namespace `pulse` устанавливаются Redis (Helm chart Bitnami), Prometheus, Alertmanager, приложение, Ingress и HPA. Используется публичный образ bitnamilegacy версии Redis, указанной в чарте. Скрипт использует Grafana и kube-state-metrics в namespace `monitoring`, устанавливая недостающие сервисы для нового кластера. В выполненном опыте оба компонента уже работали в двухузловом локальном профиле `sf-sentiment`. Для этого Mac перед командами можно активировать окружение:

```sh
export PATH="$HOME/Skillfactory/.tools/bin:$PATH"
export KUBECONFIG="$HOME/.kube/sf-sentiment.config"
export DOCKER_HOST="unix://$HOME/.colima/sf-sentiment/docker.sock"
export MINIKUBE_PROFILE=sf-sentiment
```

Для доступа с macOS откройте нужные порты в отдельных терминалах; при повторном обращении используйте уже открытые соединения:

```sh
kubectl -n ingress-nginx port-forward svc/ingress-nginx-controller 18085:80
kubectl -n monitoring port-forward svc/obs-grafana 13001:80
kubectl -n pulse port-forward svc/pulse-mon-prometheus-server 19095:80
kubectl -n pulse port-forward svc/pulse-mon-alertmanager 19096:9093
```

```sh
curl -fsS -H 'Host: pulse.test' -H 'Content-Type: application/json' \
  -d '{"timestamp":"2026-12-05T00:00:00Z","cpu":43.2,"rps":501}' \
  'http://127.0.0.1:18085/metrics?stream=demo'
curl -fsS -H 'Host: pulse.test' 'http://127.0.0.1:18085/analyze?stream=demo'
```

[Трафик и реплики](http://127.0.0.1:13001/d/pulse-traffic/streampulse-c2b7-http-and-scaling) · [Аналитика](http://127.0.0.1:13001/d/pulse-analysis/streampulse-c2b7-analytics) · [Prometheus](http://127.0.0.1:19095) · [Alertmanager](http://127.0.0.1:19096).

## Проверка

```sh
go test -race ./...
python3 tests/quality.py
python3 tests/cache_cycle.py
python3 -m venv .venv
.venv/bin/pip install -r tests/requirements.txt
.venv/bin/python tests/load.py --rate 500 --seconds 300 --stream steady --series /tmp/steady.csv
.venv/bin/python tests/load.py --rate 1100 --seconds 60 --stream peak --series /tmp/peak.csv
```

Генератор на основе HTTP-клиентов Locust отправляет события в восемь потоков с фиксированной целевой интенсивностью. JSON в stdout содержит время, статусы, среднюю и p95; CSV — число полученных и успешных ответов за секунду. Для чистого прогона используйте новый префикс потоков.

Кэш измеряется из отдельного пода: одна реплика, один заполненный поток, неизменные данные и порядок серий off/on/on/off. Пример после теста с префиксом steady:

```sh
docker build -t pulse-read-test:1 -f tests/Dockerfile.wrk tests
minikube -p "$MINIKUBE_PROFILE" image load pulse-read-test:1
kubectl -n pulse run pulse-bench --image=pulse-read-test:1 --image-pull-policy=Never --restart=Never --command -- sleep 86400
bash tests/cache-bench.sh steady0
bash tests/fixed-cache.sh steady0
```

Если тестовый под pulse-bench уже запущен, используйте его повторно. Второй скрипт измеряет чтения при равной интенсивности: 500 запросов/с суммарно, режимы чередуются в порядке off/on/on/off, каждый ответ сверяется по SHA-256 и заголовку кэша.

Для профилирования откройте порт 6060 одного пода и выполните `go tool pprof -top 'http://localhost:6060/debug/pprof/profile?seconds=20'`. Порт pprof доступен только внутри кластера либо через явный port-forward. Команды для снимков состояния: `kubectl -n pulse get hpa,pods` и `kubectl -n pulse get events --field-selector reason=SuccessfulRescale`.

## Результаты эксперимента

| Проверка | Измерено |
|---|---|
| 500 RPS в течение 5 минут | 150 000 ответов HTTP 200; p95 1,79 мс |
| Пиковая минута | 66 000 ответов HTTP 200; 1099,99 успешного запроса/с; p95 1,52 мс |
| CPU-HPA | В ходе нагрузки готовых реплик стало 3, 4, затем 5 при исходных 2 |
| Прогноз и обнаружение | 580 из 600 прогнозов в допуске ±10%; обнаружены 20 из 20 всплесков, ложных тревог 0 из 580 нормальных событий |
| Кэш при 500 чтениях/с суммарно | 15 000 запросов каждого режима. Среднее 0,3283 → 0,2296 мс (−30,1%) |
| Кэш при насыщении | Средняя задержка wrk по двум сериям на режим 13,15 → 12,375 мс (−5,9%) |

[Нагрузочный тест](evidence/steady.json) · [Пиковая минута](evidence/peak.json) · [Фиксированная интенсивность чтения](evidence/cache-fixed.json) · [Серии wrk](evidence/cache-bench.txt).

## Границы стенда

Redis работает без дисковой персистентности. Для каждого имени остаются до 51 значения и номер версии. Готовые ответы имеют TTL 60 секунд; политика volatile-lru позволяет вытеснять ключи с TTL. После добавления события снимок инвалидируется; перед публикацией нового кэша проверяется версия окна. Демонстрационный стенд рассчитан на доверенную локальную сеть и ограниченное число именованных потоков.

Логи и снимки запуска находятся в `evidence/`. Подробные результаты приведены в [техническом отчёте](Отчёт.pdf) и [презентации](Презентация.pdf).
