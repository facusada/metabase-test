# ETL + Metabase (local)

## 1) Levantar stack
```bash
cp .env.example .env
docker compose up -d mysql metabase
```

Metabase queda en: [http://localhost:3002](http://localhost:3002)

## 2) Correr ETL manual
Dry-run (no escribe DB):
```bash
docker compose run --rm etl python run_etl.py --from 2026-01-20 --to 2026-05-20 --only all --dry-run
```

Carga real:
```bash
docker compose run --rm etl python run_etl.py --from 2026-01-20 --to 2026-05-20 --only all
```

## 3) Verificar tablas en MySQL
```bash
docker compose exec mysql mysql -u${MYSQL_USER} -p${MYSQL_PASSWORD} ${ETL_MYSQL_DATABASE} -e "SHOW TABLES;"
docker compose exec mysql mysql -u${MYSQL_USER} -p${MYSQL_PASSWORD} ${ETL_MYSQL_DATABASE} -e "SELECT COUNT(*) AS jira_rows FROM prd_jira;"
docker compose exec mysql mysql -u${MYSQL_USER} -p${MYSQL_PASSWORD} ${ETL_MYSQL_DATABASE} -e "SELECT COUNT(*) AS kimai_rows FROM prd_clockify;"
```

## 4) Conectar Metabase a MySQL local
1. Entrar a Metabase en `localhost:3002` y completar onboarding.
2. Agregar base de datos:
   - Engine: `MySQL`
   - Host: `mysql` (si Metabase está en Docker) o `127.0.0.1` con puerto `3307` (si conectás desde host)
   - DB: `${ETL_MYSQL_DATABASE}`
   - User/Password: `${MYSQL_USER}` / `${MYSQL_PASSWORD}`
3. Guardar y luego usar `Sync database schema now` en Admin > Databases.
4. Verificar que aparecen `prd_jira`, `prd_clockify`, `prd_clientes`.

## 5) Cron opcional (host)
Ejemplo diario 03:00:
```cron
0 3 * * * cd /ruta/al/repo && docker compose run --rm etl python run_etl.py --from $(date -d '30 days ago' +\%F) --to $(date +\%F) --only all >> etl.log 2>&1
```

## Notas
- El ETL usa extracción paginada de Jira y Kimai.
- Si una API devuelve vacío o menos de mínimos (`MIN_ROWS_*`), evita `TRUNCATE` de esa tabla.
- `prd_clientes` se arma desde `CLIENTS_CSV_PATH` (si existe) o derivado de los datos extraídos.
