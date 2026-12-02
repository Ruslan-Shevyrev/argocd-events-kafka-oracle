# События Argo CD в Kafka и Oracle

[Read in English](README.MD)

Producer читает поток событий приложений Argo CD и публикует их в Kafka. Consumer читает топик `ARGOCD_EVENTS` и обновляет состояние приложений в Oracle.

## Настройка

Требуется Python 3.11 или новее. Установите зависимости из корня репозитория:

```sh
python -m pip install -r requirements.txt
```

Задайте `APEX_DSN`, `APEX_USER` и `APEX_PASSWORD` в окружении или заполните
`DSN`, `USER` и `PASSWORD` в секции `[db]` файла `config/config.ini`.
Переменные окружения имеют приоритет.

Consumer подключается к Oracle с указанными учётными данными. Producer также
может получить их из Vault. Для этого нужен модуль с `val.Vault` и параметры
`VAULT_URL`, `VAULT_CERT_PATH` и `LOKI_URL`.

| Параметр | Назначение | По умолчанию |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVER` | Адрес брокера Kafka | `oraapex-prod:9092` |
| `ARGOID` | Идентификатор экземпляра Argo CD для producer | `1` |
| `ARGO_TIMEOUT` | Тайм-аут HTTP-запроса к Argo CD в секундах | `10` |
| `LOKI_JOB_NAME` | Имя сервиса в консольных логах | `argocd-producer` или `argocd-consumer` |

## Подготовка Oracle

Перед первым запуском на новой базе выполните
[DDL схемы](oracle-setup/application_schema.sql) от имени владельца схемы
и добавьте строку в `ARGOCD_INFO` для каждого экземпляра Argo CD.
Порядок действий и пример вставки приведены в [инструкции по Oracle](oracle-setup/README.md).

## Запуск

При развёртывании сохраните папку [sql/](sql/) рядом с `producer/` и
`consumer/`. Оба процесса читают запросы при запуске. После обновления
SQL-файлов перезапустите соответствующий процесс.

Запустите producer и consumer в отдельных процессах:

```sh
python producer/main.py
python consumer/main.py
```

Consumer подтверждает offset в Kafka после коммита транзакции Oracle. При
ошибке Oracle процесс завершается. После перезапуска чтение продолжается с
последней подтверждённой позиции. Некорректные сообщения записываются в лог
с указанием топика, партиции и offset, после чего consumer подтверждает их.

Приложение со статусом `Missing` сохраняется в Oracle с этим статусом.
Событие `DELETED` удаляет запись. Запрос `INSERT_ARGOCD_SILENCE_EVENTS`
проверяет уникальность записи об операции по идентификатору Argo CD,
идентификатору приложения и времени начала. В `EVENT_TS` используется
московское время для совместимости с существующими записями.

<table>
	<tr>
		<td valign="center" width="49%"><img src="https://github.com/Ruslan-Shevyrev/Ruslan-Shevyrev/blob/main/logoRS/logo_mini.gif" title="logo"></td>
		<td valign="center" width="49%"><img src="https://github.com/Ruslan-Shevyrev/Ruslan-Shevyrev/blob/main/logoRS/logoRS_FULL.png" title="RuslanShevyrev"></td>
	</tr>
</table>